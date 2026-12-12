import json
from terminal.prediction_lab.event_report import render


def test_external_headline_cannot_break_out_of_inert_json():
    attack='</script><script>window.injected=true</script>'
    report={'result':{'cases':[{'question':attack}],'events':[{'id':'e'}]}}
    html=render(report,{}).decode()
    assert attack not in html
    data=html.split('data-compression="none">')[1].split('</script>')[0]
    assert json.loads(data)['cases'][0]['question']==attack


def test_no_announcement_page_keeps_quality_without_raw_transition_duplication():
    html=render({'result':{'events':[],'quality':{'raw_count':10},'traces':[{'raw':'x'*10000}]}},{'observations':[{'huge':'x'*10000}]}).decode()
    data=json.loads(html.split('data-compression="none">')[1].split('</script>')[0])
    assert data['quality']['raw_count']==10 and data['books']==data['traces']==[]


def test_large_payload_is_losslessly_embedded_and_bounded():
    import gzip,base64
    text='large retained evidence '*60000
    html=render({'result':{'cases':[{'reason':text}],'events':[{'id':'e'}]}},{}).decode()
    packed=html.split('data-compression="gzip">')[1].split('</script>')[0]
    assert json.loads(gzip.decompress(base64.b64decode(packed)))['cases'][0]['reason']==text
    assert len(html)<100000
