"""Immutable segmented raw evidence, bounded admission and streaming verification.

Only raw WS frames and content-addressed HTTP bodies belong here. Expanded
order books and trade rows are derived offline, not duplicated in this tape.
Closed segment manifests are published atomically. A missing final manifest
or an open tail is never a completed recording.
"""
from __future__ import annotations

from collections import Counter
import gzip
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import threading
import time
import zlib

HEADER_SCHEMA="prediction-lab/window-tape-header-v1"
SEGMENT_SCHEMA="prediction-lab/window-tape-segment-v1"
TAPE_SCHEMA="prediction-lab/window-tape-v1"
DEFAULT_LIMITS={"max_physical_bytes":768_000_000,"max_decoded_bytes":4_000_000_000,
    "max_ws_frames":1_500_000,"segment_physical_bytes":8_000_000,
    "segment_decoded_bytes":64_000_000,"max_line_bytes":16_000_000,
    "max_frame_bytes":4_000_000,"max_blob_bytes":16_000_000,
    "max_duration_ms":2_700_000,"control_reserve_bytes":8_000_000}
HARD_LIMITS={**DEFAULT_LIMITS,"max_ws_frames":3_000_000,"max_duration_ms":7_200_000}
CHUNK_BYTES=65_536
MAX_CONTROL=4_000_000
MAX_SEGMENTS=512
MAX_BLOBS=10_000
MAX_STREAMS=32
FINAL_BASE_RESERVE=262_144
SEGMENT_INDEX_RESERVE=8192
SUMMARY_CAP=131_072
WS_STREAMS={"ws_frames","ws","ws-frames.jsonl"}
FORBIDDEN_STREAMS={"book_events","book-events.jsonl","trades","trades.jsonl","observations","observations.jsonl"}


class TapeError(ValueError):pass
class IncompleteTapeError(TapeError):pass


def encode(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode("utf-8")


def _utf8_size(value,bound):
    if len(value)>bound:raise TapeError("text size limit reached before encoding")
    size=0
    for offset in range(0,len(value),CHUNK_BYTES):
        size+=len(value[offset:offset+CHUNK_BYTES].encode("utf-8"))
        if size>bound:raise TapeError("UTF-8 size limit reached before encoding")
    return size


def _bounded_encode(value,bound):
    """Preflight exact JSON string costs without allocating an oversized line."""
    remaining=bound;active=set()
    def charge(amount):
        nonlocal remaining
        remaining-=amount
        if remaining<0:raise TapeError("encoded JSON size limit reached")
    def visit(item,depth=0):
        if depth>64:raise TapeError("JSON nesting limit reached")
        if isinstance(item,str):
            size=_utf8_size(item,remaining)
            extra=item.count('"')+item.count('\\')
            for code in range(32):extra+=item.count(chr(code))*(1 if code in (8,9,10,12,13) else 5)
            charge(size+extra+2)
        elif item is None:charge(4)
        elif type(item) is bool:charge(4 if item else 5)
        elif type(item) is int:charge(len(str(item)))
        elif type(item) is float:
            if not math.isfinite(item):raise TapeError("non-finite JSON value")
            charge(len(repr(item)))
        elif isinstance(item,(dict,list,tuple)):
            if id(item) in active:raise TapeError("circular JSON value")
            if len(item)>remaining:raise TapeError("JSON container size limit")
            active.add(id(item));charge(2+max(0,len(item)-1))
            if isinstance(item,dict):
                charge(len(item))
                for key,child in item.items():
                    if not isinstance(key,str):raise TapeError("canonical JSON object keys must be strings")
                    visit(key,depth+1);visit(child,depth+1)
            else:
                for child in item:visit(child,depth+1)
            active.remove(id(item))
        else:raise TapeError("unsupported canonical JSON value")
    visit(value)
    raw=encode(value)
    if len(raw)>bound:raise TapeError("encoded JSON size limit reached")
    return raw


def digest(raw):return hashlib.sha256(raw).hexdigest()


def _integer(value,label):
    if type(value) is not int or value<0:raise TapeError(label+" must be a nonnegative integer")
    return value


def _root(path):
    path=Path(path).absolute()
    if any(p.is_symlink() for p in (path,*path.parents)):raise TapeError("symlink path refused")
    return path


def _path(root,name):
    if not isinstance(name,str) or len(name)>240 or "\\" in name:
        raise TapeError("unsafe tape path")
    p=PurePosixPath(name)
    if p.is_absolute() or not p.parts or any(part in (".","..","") for part in p.parts):
        raise TapeError("unsafe tape path")
    result=_root(root.joinpath(*p.parts))
    if not result.is_relative_to(root):raise TapeError("path escapes tape")
    return result


def _limits(overrides=None):
    limits=dict(DEFAULT_LIMITS)
    if overrides:
        if not isinstance(overrides,dict) or set(overrides)-set(limits):raise TapeError("unknown tape limit")
        limits.update(overrides)
    for key,value in limits.items():
        if type(value) is not int or not 0<value<=HARD_LIMITS[key]:raise TapeError("invalid hard tape limit: "+key)
    if limits["control_reserve_bytes"]<4096 or limits["control_reserve_bytes"]>=min(limits["max_physical_bytes"],limits["max_decoded_bytes"]):
        raise TapeError("invalid finalization reserve")
    return limits


def _gzip_bound(size):return size+size//1000+256 if size else 0


def _fsync_dir(path):
    fd=os.open(path,os.O_RDONLY)
    try:os.fsync(fd)
    finally:os.close(fd)


def _publish(path,raw):
    """No existing evidence is replaced. Only our publication temporary moves."""
    temp=path.with_name(path.name+".publishing")
    with temp.open("xb") as stream:
        stream.write(raw);stream.flush();os.fsync(stream.fileno())
    os.link(temp,path)  # Atomic, fails rather than replacing an existing target.
    temp.unlink()
    _fsync_dir(path.parent)


def _rename_new(source,target):
    os.link(source,target)
    source.unlink()
    _fsync_dir(target.parent)


class WindowTapeWriter:
    def __init__(self,root,*,metadata,deadline_ms,limits=None):
        self.root=_root(root);self.limits=_limits(limits)
        self.started_at={"wall_ns":time.time_ns(),"monotonic_ns":time.monotonic_ns()}
        self.started_ms=self.started_at["wall_ns"]//1_000_000
        self.deadline_ms=_integer(deadline_ms,"deadline_ms")
        duration=self.deadline_ms-self.started_ms
        if not 0<duration<=self.limits["max_duration_ms"]:raise TapeError("deadline exceeds explicit bounded session")
        self.monotonic_deadline=time.monotonic()+duration/1000
        if self.root.exists():raise TapeError("new immutable tape destination required")
        self.root.mkdir(parents=True);(self.root/"segments").mkdir();(self.root/"blobs").mkdir()
        self.lock=threading.RLock();self.used=0;self.decoded_used=0;self.rows=0;self.ws_frames=0
        self.failure=None;self.sealed=False;self.segments=[];self.blobs={};self.streams=Counter()
        self.logical_hash=hashlib.sha256();self.pending=b"";self.current=None;self.final_manifest=None;self.last_recorded_at=None
        self.final_index_bytes=0
        header={"schema":HEADER_SCHEMA,"started_ms":self.started_ms,"deadline_ms":self.deadline_ms,
            "limits":self.limits,"metadata":metadata,"canonical_raw_only":True,"started_at":self.started_at}
        self._control("header.json",header)
        self.header_sha256=digest(encode(header))

    def _control(self,name,value):
        raw=_bounded_encode(value,MAX_CONTROL)
        if len(raw)>MAX_CONTROL:raise TapeError("control manifest bound exceeded")
        if self.used+len(raw)>self.limits["max_physical_bytes"] or self.decoded_used+len(raw)>self.limits["max_decoded_bytes"]:
            raise TapeError("finalization storage limit reached")
        _publish(_path(self.root,name),raw);self.used+=len(raw);self.decoded_used+=len(raw)
        return {"path":name,"bytes":len(raw),"sha256":digest(raw)}

    def _admit(self,physical,decoded,*,deadline=True):
        if self.sealed:raise TapeError("tape already sealed")
        if self.failure:raise TapeError("tape failed: "+self.failure)
        if deadline and (time.time_ns()//1_000_000>self.deadline_ms or time.monotonic()>self.monotonic_deadline):
            raise TapeError("absolute tape deadline reached")
        reserve=self.limits["control_reserve_bytes"]
        if self.used+physical+reserve>self.limits["max_physical_bytes"]:raise TapeError("whole-tape physical limit reached")
        if self.decoded_used+decoded+reserve>self.limits["max_decoded_bytes"]:raise TapeError("whole-tape decoded limit reached")
        if self.final_index_bytes+SEGMENT_INDEX_RESERVE+FINAL_BASE_RESERVE>MAX_CONTROL:
            raise TapeError("final manifest index capacity reached")

    def _open(self):
        index=len(self.segments)
        if index>=MAX_SEGMENTS:raise TapeError("segment count limit reached")
        name=f"segments/{index:06d}.open.gz"
        self.current={"index":index,"open_path":name,"handle":_path(self.root,name).open("xb"),
            "physical_bytes":0,"decoded_bytes":0,"physical_hash":hashlib.sha256(),
            "decoded_hash":hashlib.sha256(),"rows":0,"first_sequence":self.rows+1,"streams":Counter()}

    def _chunks(self,raw):
        combined=self.pending+raw;full=len(combined)//CHUNK_BYTES*CHUNK_BYTES
        pieces=[gzip.compress(combined[i:i+CHUNK_BYTES],compresslevel=3,mtime=0) for i in range(0,full,CHUNK_BYTES)]
        return pieces,combined[full:]

    def _write_chunks(self,pieces):
        for raw in pieces:
            self.current["handle"].write(raw)
            self.current["physical_hash"].update(raw);self.current["physical_bytes"]+=len(raw);self.used+=len(raw)
        self.current["handle"].flush()

    def row(self,stream,value):
        with self.lock:
            try:
                if not isinstance(stream,str) or not re.fullmatch(r"[a-z][a-z0-9_.-]{0,63}",stream):raise TapeError("invalid logical stream")
                if stream in FORBIDDEN_STREAMS:raise TapeError("expanded market data must be derived offline, not duplicated")
                if stream not in self.streams and len(self.streams)>=MAX_STREAMS:raise TapeError("stream count limit reached")
                if stream in WS_STREAMS:
                    if not isinstance(value,dict) or not isinstance(value.get("raw_text"),str):raise TapeError("WS frame requires exact raw_text")
                    _utf8_size(value["raw_text"],self.limits["max_frame_bytes"])
                    if self.ws_frames>=self.limits["max_ws_frames"]:raise TapeError("WS frame count limit reached")
                stamp={"wall_ns":time.time_ns(),"monotonic_ns":time.monotonic_ns()}
                if (self.last_recorded_at and (stamp["wall_ns"]<self.last_recorded_at["wall_ns"]
                        or stamp["monotonic_ns"]<self.last_recorded_at["monotonic_ns"])):
                    raise TapeError("recording clock rolled back")
                drift=(stamp["wall_ns"]-self.started_at["wall_ns"])-(stamp["monotonic_ns"]-self.started_at["monotonic_ns"])
                if abs(drift)>250_000_000:raise TapeError("recording wall/monotonic clock discontinuity")
                envelope={"sequence":self.rows+1,"stream":stream,"value":value,"recorded_at":stamp}
                raw=_bounded_encode(envelope,self.limits["max_line_bytes"]-1)+b"\n"
                if len(raw)>self.limits["max_line_bytes"]:raise TapeError("logical line size limit reached")
                pieces,tail=self._chunks(raw);physical=sum(map(len,pieces))+_gzip_bound(len(tail))
                if self.current and (self.current["decoded_bytes"]+len(raw)>self.limits["segment_decoded_bytes"]
                        or self.current["physical_bytes"]+physical>self.limits["segment_physical_bytes"]):
                    self.flush();pieces,tail=self._chunks(raw);physical=sum(map(len,pieces))+_gzip_bound(len(tail))
                if len(raw)>self.limits["segment_decoded_bytes"] or physical>self.limits["segment_physical_bytes"]:
                    raise TapeError("single record cannot fit bounded segment")
                self._admit(physical,len(raw))
                if self.current is None:self._open()
                self._write_chunks(pieces);self.pending=tail
                self.current["decoded_hash"].update(raw);self.current["decoded_bytes"]+=len(raw)
                self.current["rows"]+=1;self.current["streams"][stream]+=1
                self.decoded_used+=len(raw);self.rows+=1;self.streams[stream]+=1;self.logical_hash.update(raw)
                if stream in WS_STREAMS:self.ws_frames+=1
                self.last_recorded_at=stamp
                return envelope
            except Exception as exc:
                self.failure=self.failure or f"{type(exc).__name__}: {str(exc)[:240]}"
                raise

    def put_blob(self,raw,media_type="application/octet-stream"):
        with self.lock:
            try:
                if not isinstance(raw,bytes):raise TapeError("blob must be bytes")
                if not isinstance(media_type,str) or len(media_type)>128:raise TapeError("blob media type bound")
                if len(raw)>self.limits["max_blob_bytes"]:raise TapeError("blob size limit reached")
                sha=digest(raw)
                if sha in self.blobs:
                    self._admit(_gzip_bound(len(self.pending)),0)
                    return dict(self.blobs[sha]["reference"])
                if len(self.blobs)>=MAX_BLOBS:raise TapeError("blob count limit reached")
                ref={"path":f"blobs/{sha}.bin","sha256":sha,"bytes":len(raw)}
                info={"schema":"prediction-lab/window-blob-v1","reference":ref,"media_type":media_type}
                info_raw=_bounded_encode(info,MAX_CONTROL)
                expected_control={"path":f"blobs/{sha}.json","bytes":len(info_raw),"sha256":digest(info_raw)}
                index_size=len(encode({**info,"manifest":expected_control}))+1
                if self.final_index_bytes+index_size+SEGMENT_INDEX_RESERVE+FINAL_BASE_RESERVE>MAX_CONTROL:
                    raise TapeError("final manifest index capacity reached")
                self._admit(len(raw)+len(info_raw)+_gzip_bound(len(self.pending)),len(raw)+len(info_raw))
                path=_path(self.root,ref["path"])
                with path.open("xb") as handle:
                    handle.write(raw);handle.flush();os.fsync(handle.fileno())
                self.used+=len(raw);self.decoded_used+=len(raw)
                control=self._control(f"blobs/{sha}.json",info)
                self.blobs[sha]={**info,"manifest":control}
                self.final_index_bytes+=index_size
                return dict(ref)
            except Exception as exc:
                self.failure=self.failure or f"{type(exc).__name__}: {str(exc)[:240]}";raise

    def http(self,response):
        with self.lock:
            ref=self.put_blob(response["body"])
            receipt=dict(response["receipt"])
            if receipt.get("body_sha256") not in (None,ref["sha256"]):
                self.failure="HTTP body hash mismatch";raise TapeError(self.failure)
            receipt.update(body_sha256=ref["sha256"],body_ref=ref)
            self.row("http_receipts",receipt)
            return ref

    def flush(self):
        with self.lock:
            if self.sealed:raise TapeError("tape already sealed")
            if self.current is None:return None
            try:
                if self.pending:self._write_chunks([gzip.compress(self.pending,compresslevel=3,mtime=0)]);self.pending=b""
                c=self.current;c["handle"].flush();os.fsync(c["handle"].fileno());c["handle"].close()
                data_path=f"segments/{c['index']:06d}.jsonl.gz"
                _rename_new(_path(self.root,c["open_path"]),_path(self.root,data_path))
                segment={"schema":SEGMENT_SCHEMA,"index":c["index"],"data_path":data_path,
                    "physical_bytes":c["physical_bytes"],"physical_sha256":c["physical_hash"].hexdigest(),
                    "decoded_bytes":c["decoded_bytes"],"decoded_sha256":c["decoded_hash"].hexdigest(),
                    "rows":c["rows"],"first_sequence":c["first_sequence"],"last_sequence":self.rows,
                    "streams":dict(c["streams"])}
                control=self._control(f"segments/{c['index']:06d}.json",segment)
                entry={**segment,"manifest":control};entry_size=len(encode(entry))+1
                if entry_size>SEGMENT_INDEX_RESERVE:raise TapeError("segment manifest index bound")
                self.segments.append(entry);self.final_index_bytes+=entry_size;self.current=None
                return dict(segment)
            except Exception as exc:
                self.failure=self.failure or f"{type(exc).__name__}: {str(exc)[:240]}";raise

    checkpoint=flush

    def seal(self,status="completed",summary=None):
        with self.lock:
            if self.sealed:return self.final_manifest
            if status not in ("completed","no_event","failed","cancelled"):raise TapeError("invalid terminal tape status")
            _bounded_encode(summary or {},SUMMARY_CAP)
            self.flush()
            requested=status
            if self.failure:status="failed"
            manifest={"schema":TAPE_SCHEMA,"status":status,"requested_status":requested,
                "completed":status=="completed","sealed":True,"failure":self.failure,
                "header_sha256":self.header_sha256,"segments":self.segments,"blobs":list(self.blobs.values()),
                "rows":self.rows,"ws_frames":self.ws_frames,"streams":dict(self.streams),
                "logical_sha256":self.logical_hash.hexdigest(),"physical_bytes_before_manifest":self.used,
                "decoded_bytes_before_manifest":self.decoded_used,"ended_ms":time.time_ns()//1_000_000,
                "summary":summary or {}}
            self._control("manifest.json",manifest);self.sealed=True;self.final_manifest=manifest
            return manifest

    close=seal


def _read_json(path):
    size=path.stat().st_size
    if size>MAX_CONTROL:raise TapeError("control manifest size limit")
    with path.open("rb") as stream:raw=stream.read(MAX_CONTROL+1)
    if len(raw)!=size:raise TapeError("control file changed while reading")
    try:value=json.loads(raw)
    except (ValueError,UnicodeDecodeError) as exc:raise TapeError("invalid control JSON") from exc
    if not isinstance(value,dict):raise TapeError("control must be an object")
    return value,raw


def _check_file(path,size,sha):
    _integer(size,"file size")
    if path.stat().st_size!=size:raise TapeError("physical file size mismatch")
    actual=hashlib.sha256();count=0
    with path.open("rb") as stream:
        while chunk:=stream.read(CHUNK_BYTES):actual.update(chunk);count+=len(chunk)
    if count!=size or actual.hexdigest()!=sha:raise TapeError("physical file hash mismatch")


def _segment_lines(root,segment,limits):
    """Never request unbounded decompression; one logical line is bounded."""
    expected=_integer(segment["decoded_bytes"],"segment decoded bytes")
    if expected>limits["segment_decoded_bytes"]:raise TapeError("segment decoded limit")
    source=_path(root,segment["data_path"])
    _check_file(source,segment["physical_bytes"],segment["physical_sha256"])
    count=0;pending=b"";logical_hash=hashlib.sha256()
    try:
        with gzip.open(_path(root,segment["data_path"]),"rb") as stream:
            while True:
                chunk=stream.read(min(CHUNK_BYTES,expected-count+1))
                if not chunk:break
                count+=len(chunk)
                if count>expected:raise TapeError("segment decoded size mismatch")
                logical_hash.update(chunk)
                pending+=chunk
                while b"\n" in pending:
                    line,pending=pending.split(b"\n",1)
                    if len(line)+1>limits["max_line_bytes"]:raise TapeError("logical line size limit")
                    yield line+b"\n"
                if len(pending)>limits["max_line_bytes"]:raise TapeError("logical line size limit")
    except (EOFError,OSError,zlib.error) as exc:raise TapeError("invalid or truncated compressed segment") from exc
    if pending or count!=expected:raise TapeError("incomplete line or decoded segment size mismatch")
    if logical_hash.hexdigest()!=segment["decoded_sha256"]:raise TapeError("consumed segment logical hash mismatch")
    _check_file(source,segment["physical_bytes"],segment["physical_sha256"])


def _verify_segments(root,segments,limits,header):
    overall=hashlib.sha256();sequence=0;frames=0;streams=Counter();decoded=0;prior_clock=None
    for index,segment in enumerate(segments):
        if segment.get("schema")!=SEGMENT_SCHEMA or type(segment.get("index")) is not int or segment.get("index")!=index:raise TapeError("segment ordering mismatch")
        if segment.get("data_path")!=f"segments/{index:06d}.jsonl.gz":raise TapeError("noncanonical segment path")
        physical=_integer(segment["physical_bytes"],"segment physical bytes")
        if physical>limits["segment_physical_bytes"]:raise TapeError("segment physical limit")
        _check_file(_path(root,segment["data_path"]),physical,segment["physical_sha256"])
        sha=hashlib.sha256();rows=0;counts=Counter();first=sequence+1
        for raw in _segment_lines(root,segment,limits):
            try:row=json.loads(raw)
            except (ValueError,UnicodeDecodeError) as exc:raise TapeError("invalid segment record") from exc
            if not isinstance(row,dict) or set(row)!={"sequence","stream","value","recorded_at"} or type(row["sequence"]) is not int or row["sequence"]!=sequence+1:
                raise TapeError("record sequence/envelope mismatch")
            stamp=row["recorded_at"]
            if not isinstance(stamp,dict) or set(stamp)!={"wall_ns","monotonic_ns"}:raise TapeError("invalid recorded_at clocks")
            for key in stamp:_integer(stamp[key],key)
            initial=header["started_at"]
            if not initial["wall_ns"]<=stamp["wall_ns"]<=header["deadline_ms"]*1_000_000+999_999 or stamp["monotonic_ns"]<initial["monotonic_ns"]:
                raise TapeError("recorded clock outside bounded session")
            drift=(stamp["wall_ns"]-initial["wall_ns"])-(stamp["monotonic_ns"]-initial["monotonic_ns"])
            if abs(drift)>250_000_000:raise TapeError("recorded clock discontinuity")
            if prior_clock and any(stamp[key]<prior_clock[key] for key in stamp):raise TapeError("recorded clock rollback")
            prior_clock=stamp
            name=row["stream"]
            if not isinstance(name,str) or not re.fullmatch(r"[a-z][a-z0-9_.-]{0,63}",name) or name in FORBIDDEN_STREAMS:
                raise TapeError("invalid canonical logical stream")
            if name in WS_STREAMS:
                value=row["value"]
                if not isinstance(value,dict) or not isinstance(value.get("raw_text"),str) or len(value["raw_text"].encode())>limits["max_frame_bytes"]:
                    raise TapeError("invalid or oversized raw frame")
                frames+=1
            sha.update(raw);overall.update(raw);sequence+=1;rows+=1;counts[name]+=1;streams[name]+=1;decoded+=len(raw)
            if frames>limits["max_ws_frames"] or decoded>limits["max_decoded_bytes"] or len(streams)>MAX_STREAMS:
                raise TapeError("whole tape logical budget exceeded")
        if (rows!=segment["rows"] or sha.hexdigest()!=segment["decoded_sha256"]
                or segment["first_sequence"]!=first or segment["last_sequence"]!=sequence or dict(counts)!=segment["streams"]):
            raise TapeError("segment logical hash/count mismatch")
    return {"rows":sequence,"ws_frames":frames,"streams":dict(streams),"logical_sha256":overall.hexdigest(),"record_decoded_bytes":decoded}


def inspect_tape(path,allow_incomplete=False,*,verify=True):
    root=_root(path);header,header_raw=_read_json(_path(root,"header.json"))
    if header.get("schema")!=HEADER_SCHEMA:raise TapeError("unsupported tape header")
    limits=_limits(header.get("limits"));start=_integer(header.get("started_ms"),"start")
    deadline=_integer(header.get("deadline_ms"),"deadline")
    if not 0<deadline-start<=limits["max_duration_ms"]:raise TapeError("invalid bounded tape deadline")
    initial=header.get("started_at")
    if not isinstance(initial,dict) or set(initial)!={"wall_ns","monotonic_ns"}:raise TapeError("missing initial source clocks")
    for key in initial:_integer(initial[key],key)
    if initial["wall_ns"]//1_000_000!=start:raise TapeError("initial wall clock mismatch")
    actual={};physical=0
    for p in root.rglob("*"):
        if p.is_symlink():raise TapeError("symlink inside tape")
        if p.is_file():actual[str(p.relative_to(root))]=p.stat().st_size;physical+=p.stat().st_size
    if physical>limits["max_physical_bytes"]:raise TapeError("whole tape physical limit")
    sealed="manifest.json" in actual
    if not sealed and not allow_incomplete:raise IncompleteTapeError("unsealed tape or incomplete tail")
    if sealed:
        manifest,manifest_raw=_read_json(_path(root,"manifest.json"))
        if manifest.get("schema")!=TAPE_SCHEMA or manifest.get("header_sha256")!=digest(header_raw):raise TapeError("tape manifest/header mismatch")
        if (manifest.get("status") not in ("completed","no_event","failed","cancelled") or manifest.get("sealed") is not True
                or manifest.get("completed") is not (manifest.get("status")=="completed")
                or (manifest.get("failure") and manifest.get("status")!="failed")):
            raise TapeError("terminal tape status is inconsistent")
        segments=manifest.get("segments",[]);blobs=manifest.get("blobs",[])
    else:
        segments=[];blobs=[];manifest_raw=b""
        for name in sorted(actual):
            if re.fullmatch(r"segments/\d{6}\.json",name):
                seg,raw=_read_json(_path(root,name));segments.append({**seg,"manifest":{"path":name,"bytes":len(raw),"sha256":digest(raw)}})
            elif re.fullmatch(r"blobs/[0-9a-f]{64}\.json",name):
                blob,raw=_read_json(_path(root,name));blobs.append({**blob,"manifest":{"path":name,"bytes":len(raw),"sha256":digest(raw)}})
        manifest={"schema":TAPE_SCHEMA,"status":"incomplete","completed":False,"sealed":False,"segments":segments,"blobs":blobs}
    if not isinstance(segments,list) or len(segments)>MAX_SEGMENTS or not isinstance(blobs,list) or len(blobs)>MAX_BLOBS:
        raise TapeError("manifest count bound")
    expected={"header.json"};decoded=len(header_raw);declared_record_bytes=0;blob_refs={}
    for segment in segments:
        control=segment["manifest"];body,raw=_read_json(_path(root,control["path"]))
        if len(raw)!=control["bytes"] or digest(raw)!=control["sha256"] or body!={k:v for k,v in segment.items() if k!="manifest"}:
            raise TapeError("segment manifest mismatch")
        for name in (control["path"],segment["data_path"]):
            if name in expected:raise TapeError("duplicate evidence path")
            expected.add(name)
        amount=_integer(segment["decoded_bytes"],"decoded bytes")
        if amount>limits["segment_decoded_bytes"]:raise TapeError("segment decoded limit")
        declared_record_bytes+=amount;decoded+=len(raw)+amount
    for blob in blobs:
        ref=blob["reference"];sha=ref["sha256"]
        if not isinstance(sha,str) or not re.fullmatch(r"[0-9a-f]{64}",sha) or ref["path"]!=f"blobs/{sha}.bin":raise TapeError("invalid blob reference")
        if _integer(ref["bytes"],"blob size")>limits["max_blob_bytes"]:raise TapeError("blob size limit")
        control=blob["manifest"];body,raw=_read_json(_path(root,control["path"]))
        if control["path"]!=f"blobs/{sha}.json" or len(raw)!=control["bytes"] or digest(raw)!=control["sha256"] or body!={k:v for k,v in blob.items() if k!="manifest"}:
            raise TapeError("blob manifest mismatch")
        for name in (control["path"],ref["path"]):
            if name in expected:raise TapeError("duplicate evidence path")
            expected.add(name)
        if verify:_check_file(_path(root,ref["path"]),ref["bytes"],sha)
        blob_refs[sha]=ref;decoded+=len(raw)+ref["bytes"]
    if decoded+len(manifest_raw)>limits["max_decoded_bytes"]:raise TapeError("whole tape decoded limit")
    if sealed:
        expected.add("manifest.json")
        if set(actual)!=expected:raise TapeError("exact immutable tape roster mismatch")
        if physical-len(manifest_raw)!=manifest.get("physical_bytes_before_manifest") or decoded!=manifest.get("decoded_bytes_before_manifest"):
            raise TapeError("whole tape physical/decoded accounting mismatch")
    else:
        missing=expected-set(actual)
        if missing:raise TapeError("closed evidence is missing")
        for extra in set(actual)-expected:
            if not re.fullmatch(r"(?:segments/\d{6}\.(?:open\.gz|jsonl\.gz|json\.publishing)|blobs/[0-9a-f]{64}\.(?:bin|json\.publishing)|manifest\.json\.publishing)",extra):
                raise TapeError("unrecognized unsealed evidence path")
    logical=_verify_segments(root,segments,limits,header) if verify else None
    if sealed and logical:
        for key in ("rows","ws_frames","streams","logical_sha256"):
            if manifest.get(key)!=logical[key]:raise TapeError("whole tape logical accounting mismatch")
    return {"path":str(root),"header":header,"manifest":manifest,"limits":limits,"sealed":sealed,
        "completed":sealed and manifest.get("status")=="completed","status":manifest.get("status"),
        "physical_bytes":physical,"decoded_bytes":decoded+len(manifest_raw),"segments":segments,"blobs":blob_refs,
        "logical":logical,"incomplete_tail_paths":sorted(set(actual)-expected) if not sealed else [],"verified":verify}


def iter_rows(path,stream=None,allow_incomplete=False):
    inspection=inspect_tape(path,allow_incomplete=allow_incomplete,verify=True)
    root=Path(inspection["path"])
    for segment in inspection["segments"]:
        for raw in _segment_lines(root,segment,inspection["limits"]):
            row=json.loads(raw)
            if stream is None or row["stream"]==stream:yield row


def read_blob(path,reference,*,max_bytes=None):
    inspection=inspect_tape(path,verify=False)
    ref=inspection["blobs"].get(reference.get("sha256"))
    if ref!=reference:raise TapeError("blob reference is not in immutable manifest")
    bound=inspection["limits"]["max_blob_bytes"] if max_bytes is None else _integer(max_bytes,"blob read bound")
    if ref["bytes"]>bound:raise TapeError("blob read bound exceeded")
    source=_path(Path(inspection["path"]),ref["path"]);_check_file(source,ref["bytes"],ref["sha256"])
    with source.open("rb") as handle:raw=handle.read(ref["bytes"]+1)
    if len(raw)!=ref["bytes"] or digest(raw)!=ref["sha256"]:raise TapeError("blob changed while reading")
    return raw


TapeWriter=WindowTapeWriter
