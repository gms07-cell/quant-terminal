"""Reproducible free local runtime setup; never contacts a brokerage or paid API.

Run from any directory with the existing project Python. Network permission is
needed for a new install; --build-only uses the already downloaded runtime.
All packages, source and outputs live below quant-terminal.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from datetime import datetime, timezone

ROOT=Path(__file__).resolve().parents[1]
COMMIT="32a302a9a0fde64c0435798c0c4cb2c2309873ed"
LEAN_SHA256="de7e3aad21d350e71af03f42d3b8918d44341bb2d9e3a2e4cc02fbfde516fabb"
INSTALLER_SHA256="082f7685e156738a1b2e2ed8381a621870d4ce8e8c59278034556f05c186eb2e"
parser=argparse.ArgumentParser(description=__doc__)
parser.add_argument("--build-only",action="store_true")
args=parser.parse_args()
env=dict(os.environ)
env.update(DOTNET_CLI_HOME=str(ROOT/".runtime/dotnet-home"),DOTNET_CLI_TELEMETRY_OPTOUT="1",
           DOTNET_GENERATE_ASPNET_CERTIFICATE="false",NUGET_PACKAGES=str(ROOT/".runtime/nuget"),
           UV_CACHE_DIR=str(ROOT/".runtime/uv-cache"),UV_PYTHON_INSTALL_DIR=str(ROOT/".runtime/python"))
def run(cmd):
    print("Running:", " ".join(map(str,cmd)),flush=True)
    subprocess.run(list(map(str,cmd)),cwd=ROOT,env=env,check=True,timeout=600)
def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream,"sha256").hexdigest()

def download(url, target, expected):
    if not target.exists():
        with tempfile.TemporaryDirectory(dir=target.parent) as folder:
            temp=Path(folder)/target.name
            run(["curl","--fail","--location","--max-time","180",url,"-o",temp])
            if digest(temp)!=expected:
                raise ValueError(f"Unexpected checksum for {url}. Check the upstream version before installing.")
            temp.replace(target)
    elif digest(target)!=expected:
        raise ValueError(f"Unexpected checksum for {target}. Inspect the existing file before continuing.")
    return target

dotnet=ROOT/".runtime/dotnet/dotnet"
if not args.build_only:
    if not dotnet.exists():
        installer=download("https://dot.net/v1/dotnet-install.sh",ROOT/"integrations/dotnet-install.sh",INSTALLER_SHA256)
        run(["bash",installer,"--version","10.0.404","--install-dir",ROOT/".runtime/dotnet","--no-path"])
    source=ROOT/"integrations/Lean"
    if not source.exists():
        archive=ROOT/"integrations/lean-source.tar.gz"
        download(f"https://codeload.github.com/QuantConnect/Lean/tar.gz/{COMMIT}",archive,LEAN_SHA256)
        with tempfile.TemporaryDirectory(dir=source.parent) as folder:
            extracted=Path(folder)/"Lean"
            extracted.mkdir()
            run(["tar","-xzf",archive,"--strip-components=1","-C",extracted])
            extracted.rename(source)
    uv=ROOT/".runtime/bootstrap/bin/uv"
    if not uv.exists():run([sys.executable,"-m","pip","install","--target",ROOT/".runtime/bootstrap","uv==0.13.9"])
    qpython=ROOT/".runtime/qlib/bin/python"
    if not qpython.exists():
        run([uv,"python","install","3.12.16","--no-bin"])
        run([uv,"venv","--managed-python","--python","3.12.16",ROOT/".runtime/qlib"])
    run([uv,"pip","install","--python",qpython,"-r",ROOT/"integrations/qlib-requirements.lock"])
for project in (ROOT/"integrations/Lean/Launcher/QuantConnect.Lean.Launcher.csproj",ROOT/"integrations/TerminalAlgorithm/TerminalAlgorithm.csproj"):
    command=[dotnet,"build",project,"-c","Release","-p:NuGetAudit=false","-p:RunAnalyzers=false","-p:UseSharedCompilation=false","--nologo","-v:q"]
    if args.build_only:command.append("--no-restore")
    run(command)
source=ROOT/"integrations/TerminalAlgorithm/TerminalAlgorithm.cs"
binary=ROOT/"integrations/TerminalAlgorithm/bin/Release/TerminalAlgorithm.dll"
info={"lean_commit":COMMIT,"source_sha256":digest(source),"binary_sha256":digest(binary),"sdk":"10.0.404",
      "built_at":datetime.now(timezone.utc).isoformat()}
archive=ROOT/"integrations/lean-source.tar.gz"
if archive.exists():info["source_archive_sha256"]=digest(archive)
(ROOT/"integrations/build-info.json").write_text(json.dumps(info,indent=2)+"\n")
print("Built and hashed the native adapter. Run tests and an experiment to verify execution.")
