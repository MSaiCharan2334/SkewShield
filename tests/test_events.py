import json
from skewshield.events import summarize_one_file, pct


def test_event_parser(tmp_path):
    p=tmp_path / 'spark-events'
    events=[]
    for d in (10,20,30):
        events.append({'Event':'SparkListenerTaskEnd','Stage ID':3,'Stage Attempt ID':0,
                       'Task End Reason':{'Reason':'Success'},
                       'Task Info':{'Launch Time':1,'Finish Time':d+1},
                       'Task Metrics':{'Shuffle Read Metrics':{'Remote Bytes Read':10,'Local Bytes Read':20},
                                       'Shuffle Write Metrics':{'Shuffle Bytes Written':40},
                                       'Memory Bytes Spilled':0,'Disk Bytes Spilled':0}})
    p.write_text('\n'.join(map(json.dumps,events)))
    rows=summarize_one_file(p)
    assert rows[0]['task_count']==3
    assert rows[0]['task_p50_ms']==20
    assert rows[0]['shuffle_read_bytes']==90
    assert pct([10,20,30],.95)==29
