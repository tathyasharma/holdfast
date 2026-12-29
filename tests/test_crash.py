import socket

from bench.chaos import run


def test_no_job_is_lost_when_processes_are_killed(tmp_path):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    result = run(jobs=300, kills=6, workers=2, port=port, directory=tmp_path)
    assert result["states"] == {"done": 300}
    assert result["distinct_ids"] == 300
    assert result["never_run"] == 0
