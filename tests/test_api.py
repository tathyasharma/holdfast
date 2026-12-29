from fastapi.testclient import TestClient

from holdfast.server import create_app


def test_full_cycle_over_http(tmp_path):
    with TestClient(create_app(tmp_path)) as http:
        made = http.post("/queues/q/jobs", json={"payload": {"n": 1}, "key": "k"})
        assert made.status_code == 201
        again = http.post("/queues/q/jobs", json={"payload": {"n": 1}, "key": "k"})
        assert (again.status_code, again.json()["id"]) == (200, made.json()["id"])

        [job] = http.post("/queues/q/lease", json={"worker": "w"}).json()["jobs"]
        assert job["payload"] == {"n": 1}
        assert "token" not in http.get(f"/jobs/{job['id']}").json()
        assert http.post(f"/jobs/{job['id']}/ack", json={"token": "wrong"}).status_code == 409
        assert http.post(f"/jobs/{job['id']}/ack", json={"token": job["token"]}).status_code == 200
        assert http.get("/stats").json() == {"q": {"done": 1}}
        assert 'holdfast_jobs{queue="q",state="done"} 1' in http.get("/metrics").text


def test_bad_requests_are_refused(tmp_path):
    with TestClient(create_app(tmp_path)) as http:
        assert http.post("/queues/bad name/jobs", json={}).status_code == 422
        assert http.post("/queues/q/jobs", json={"max_attempts": 0}).status_code == 422
        assert http.post("/queues/q/jobs", json={"payload": "x" * 300_000}).status_code == 413
        assert http.get("/jobs/nope").status_code == 404


def test_payload_that_could_not_be_sent_to_a_worker_is_refused(tmp_path):
    with TestClient(create_app(tmp_path)) as http:
        for payload in ("NaN", r'"\ud800"'):
            body = f'{{"payload": {payload}}}'
            response = http.post(
                "/queues/q/jobs", content=body, headers={"content-type": "application/json"}
            )
            assert response.status_code == 422
        assert http.get("/stats").json() == {}
