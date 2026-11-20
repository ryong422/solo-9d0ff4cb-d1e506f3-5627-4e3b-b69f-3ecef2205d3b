"""Dependency-aware batch submission and scheduling."""

from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

from app.db import Store
from app.main import create_app
from app.scheduler import (
    DependencyCycleError,
    DuplicateJobError,
    Scheduler,
    UnknownPrerequisiteError,
)
from tests.conftest import FakeClock


@pytest.fixture
def api(db_path: str, clock: FakeClock):
    app = create_app(db_path=db_path, start_background=False, clock=clock)
    with TestClient(app) as client:
        client.clock = clock  # type: ignore[attr-defined]
        yield client


def configure(api, node_id: str, capacity: int):
    response = api.post("/nodes", json={"node_id": node_id, "capacity": capacity})
    assert response.status_code == 200, response.text
    return response.json()


def submit_batch(api, jobs):
    return api.post("/jobs/batch", json={"jobs": jobs})


def batch_job(job_id, slots, duration, depends_on=None):
    return {
        "job_id": job_id,
        "required_slots": slots,
        "max_duration_seconds": duration,
        "depends_on": depends_on or [],
    }


# ---------------------------------------------------------------------------
# Batch validation
# ---------------------------------------------------------------------------


def test_batch_may_reference_jobs_listed_later_in_same_batch(api):
    configure(api, "n1", 2)
    response = submit_batch(
        api,
        [
            batch_job("successor", 2, 5, ["prereq"]),
            batch_job("prereq", 2, 5),
        ],
    )
    assert response.status_code == 201, response.text
    # Response preserves request order even though dispatch order differs.
    jobs = response.json()["jobs"]
    assert [j["job_id"] for j in jobs] == ["successor", "prereq"]
    assert jobs[0]["status"] == "queued"
    assert jobs[0]["dependency_blocked_reason"] == "waiting_for_prerequisites"
    assert jobs[1]["status"] == "running"
    assert api.post("/jobs/prereq/release").status_code == 200
    assert api.get("/jobs/successor").json()["status"] == "running"


def test_batch_reference_unknown_job_rejects_whole_batch(api):
    configure(api, "n1", 4)
    response = submit_batch(
        api,
        [
            batch_job("a", 1, 10),
            batch_job("b", 1, 10, ["missing"]),
        ],
    )
    assert response.status_code == 400
    assert "unknown job" in response.json()["detail"]
    # Nothing from the batch was queued.
    assert api.get("/jobs").json() == []


def test_batch_cycle_rejected_and_not_queued(scheduler):
    scheduler.configure_node("n1", 4)
    with pytest.raises(DependencyCycleError):
        scheduler.submit_jobs(
            [
                {"job_id": "a", "required_slots": 1,
                 "max_duration_seconds": 5, "depends_on": ["c"]},
                {"job_id": "b", "required_slots": 1,
                 "max_duration_seconds": 5, "depends_on": ["a"]},
                {"job_id": "c", "required_slots": 1,
                 "max_duration_seconds": 5, "depends_on": ["b"]},
            ]
        )
    assert scheduler.list_jobs() == []


def test_batch_self_dependency_rejected(scheduler):
    with pytest.raises(DependencyCycleError):
        scheduler.submit_jobs(
            [
                {"job_id": "a", "required_slots": 1,
                 "max_duration_seconds": 5, "depends_on": ["a"]},
            ]
        )
    assert scheduler.list_jobs() == []


def test_batch_duplicate_ids_rejected(scheduler):
    with pytest.raises(DuplicateJobError):
        scheduler.submit_jobs(
            [
                {"job_id": "a", "required_slots": 1, "max_duration_seconds": 5},
                {"job_id": "a", "required_slots": 1, "max_duration_seconds": 5},
            ]
        )
    assert scheduler.list_jobs() == []


def test_batch_cycle_through_existing_job_is_impossible_but_unknown_is_not(scheduler):
    scheduler.configure_node("n1", 4)
    scheduler.submit_job("existing", 1, 5)
    # An existing job cannot be given new outgoing edges, so referring to it
    # is a normal dependency, not a cycle.
    scheduler.submit_jobs(
        [
            {"job_id": "new", "required_slots": 1,
             "max_duration_seconds": 5, "depends_on": ["existing"]},
        ]
    )
    assert scheduler.get_job("new")["depends_on"] == ["existing"]


def test_duplicate_existing_id_rejects_entire_batch(api):
    configure(api, "n1", 2)
    assert api.post(
        "/jobs",
        json={"job_id": "a", "required_slots": 1, "max_duration_seconds": 5},
    ).status_code == 201
    response = submit_batch(api, [batch_job("b", 1, 5), batch_job("a", 1, 5)])
    assert response.status_code == 409
    assert [j["job_id"] for j in api.get("/jobs").json()] == ["a"]


# ---------------------------------------------------------------------------
# Dispatch gating
# ---------------------------------------------------------------------------


def test_successor_waits_for_prerequisite_and_then_dispatches(api):
    configure(api, "n1", 2)
    response = submit_batch(
        api,
        [batch_job("first", 2, 10), batch_job("second", 2, 10, ["first"])],
    )
    assert response.status_code == 201, response.text
    jobs = {j["job_id"]: j for j in response.json()["jobs"]}
    assert jobs["first"]["status"] == "running"
    second = jobs["second"]
    assert second["status"] == "queued"
    assert second["depends_on"] == ["first"]
    assert second["dependency_blocked_reason"] == "waiting_for_prerequisites"
    assert second["waiting_on"] == ["first"]

    # Completing the prerequisite lets the successor take the freed slot.
    assert api.post("/jobs/first/release").json()["status"] == "completed"
    second = api.get("/jobs/second").json()
    assert second["status"] == "running"
    assert second["dependency_blocked_reason"] is None


def test_successor_dispatches_after_prerequisite_expiry_chain_blocks(scheduler, clock):
    scheduler.configure_node("n1", 2)
    scheduler.submit_jobs(
        [
            {"job_id": "first", "required_slots": 2,
             "max_duration_seconds": 5},
            {"job_id": "second", "required_slots": 2,
             "max_duration_seconds": 5, "depends_on": ["first"]},
        ]
    )
    assert scheduler.get_job("second")["status"] == "queued"
    clock.advance(5)
    scheduler.tick()

    assert scheduler.get_job("first")["status"] == "expired"
    second = scheduler.get_job("second")
    assert second["status"] == "queued"
    assert second["dependency_blocked_reason"] == "prerequisite_expired"
    assert second["waiting_on"] == ["first"]
    # The chain is not dispatched even after idle capacity exists.
    clock.advance(100)
    scheduler.tick()
    assert scheduler.get_job("second")["status"] == "queued"
    assert scheduler.get_job("second")["dependency_blocked_reason"] == (
        "prerequisite_expired"
    )
    head = scheduler.head_estimate()
    assert head["head"]["job_id"] == "second"
    assert head["blocked_reason"] == "prerequisite_expired"
    assert head["earliest_start_at"] is None


def test_transitive_chain_reports_expired_prerequisite(scheduler, clock):
    scheduler.configure_node("n1", 1)
    scheduler.submit_jobs(
        [
            {"job_id": "a", "required_slots": 1, "max_duration_seconds": 5},
            {"job_id": "b", "required_slots": 1,
             "max_duration_seconds": 5, "depends_on": ["a"]},
            {"job_id": "c", "required_slots": 1,
             "max_duration_seconds": 5, "depends_on": ["b"]},
        ]
    )
    clock.advance(5)
    scheduler.tick()
    assert scheduler.get_job("a")["status"] == "expired"
    for job_id in ("b", "c"):
        view = scheduler.get_job(job_id)
        assert view["status"] == "queued"
        assert view["dependency_blocked_reason"] == "prerequisite_expired"
        assert "a" in view["waiting_on"]


def test_dependency_blocked_head_does_not_stall_independent_job(scheduler):
    scheduler.configure_node("n1", 4)
    scheduler.submit_jobs(
        [
            # A long prerequisite occupies two slots for a while.
            {"job_id": "prereq", "required_slots": 2,
             "max_duration_seconds": 60},
            {"job_id": "blocked", "required_slots": 2,
             "max_duration_seconds": 10, "depends_on": ["prereq"]},
            # Independent job submitted later, behind the blocked head.
            {"job_id": "independent", "required_slots": 1,
             "max_duration_seconds": 10},
        ]
    )
    # While prereq runs, the blocked job would not fit; the independent job
    # still dispatches because the blocked job is not treated as the head.
    assert scheduler.get_job("prereq")["status"] == "running"
    assert scheduler.get_job("blocked")["status"] == "queued"
    assert scheduler.get_job("independent")["status"] == "running"

    # The head estimate protects the ready head (independent is running, so
    # nothing ready is queued) and reports the blocked job's reason.
    head = scheduler.head_estimate()
    assert head["head"]["job_id"] == "blocked"
    assert head["blocked_reason"] == "waiting_for_prerequisites"


def test_ready_job_behind_blocked_head_is_effective_head(scheduler):
    scheduler.configure_node("n1", 1)
    scheduler.submit_job("p", 1, 60)  # occupies the only slot
    scheduler.submit_jobs(
        [
            {"job_id": "blocked", "required_slots": 1,
             "max_duration_seconds": 10, "depends_on": ["p"]},
            {"job_id": "independent", "required_slots": 1,
             "max_duration_seconds": 10},
        ]
    )
    head = scheduler.head_estimate()
    # The readiness-ready independent job is the effective head; the queued
    # dependency-blocked job neither is the head nor delays it.
    assert head["head"]["job_id"] == "independent"
    assert head["blocked_reason"] == "waiting_for_free_slots"
    assert head["earliest_start_in_seconds"] == pytest.approx(60)


def test_blocked_prerequisite_missing_prevents_submit(scheduler):
    with pytest.raises(UnknownPrerequisiteError):
        scheduler.submit_job("a", 1, 5, depends_on=["ghost"])
    assert scheduler.list_jobs() == []


# ---------------------------------------------------------------------------
# Backfill interaction and persistence
# ---------------------------------------------------------------------------


def test_prerequisite_completion_resumes_normal_backfill(scheduler):
    scheduler.configure_node("n1", 4)
    scheduler.submit_jobs(
        [
            {"job_id": "prereq", "required_slots": 2,
             "max_duration_seconds": 60},
            {"job_id": "successor", "required_slots": 2,
             "max_duration_seconds": 10, "depends_on": ["prereq"]},
            {"job_id": "independent", "required_slots": 2,
             "max_duration_seconds": 10},
        ]
    )
    # The blocked successor must not reserve the two free slots; the later
    # independent job takes them instead.
    assert scheduler.get_job("prereq")["status"] == "running"
    assert scheduler.get_job("independent")["status"] == "running"
    assert scheduler.get_job("successor")["status"] == "queued"

    # Once the prerequisite completes, the successor rejoins the queue at its
    # original position and dispatches into the freed slots.
    scheduler.release_job("prereq")
    successor = scheduler.get_job("successor")
    assert successor["status"] == "running"
    assert successor["assigned_node"] == "n1"
    assert successor["dependency_blocked_reason"] is None


def test_successor_becomes_backfill_head_after_prerequisite_completes(scheduler):
    scheduler.configure_node("n1", 6)
    scheduler.submit_job("other", 2, 10)  # independent, holds 2 slots
    scheduler.submit_jobs(
        [
            {"job_id": "prereq", "required_slots": 2,
             "max_duration_seconds": 10},
            {"job_id": "successor", "required_slots": 5,
             "max_duration_seconds": 10, "depends_on": ["prereq"]},
        ]
    )
    assert scheduler.get_job("prereq")["status"] == "running"
    assert scheduler.get_job("successor")["status"] == "queued"

    # Completing the prerequisite makes the successor ready but unable to
    # fit (only 2 slots free); it becomes the effective head with a finite
    # earliest start at t+10, when "other" frees its slots.
    scheduler.release_job("prereq")
    successor = scheduler.get_job("successor")
    assert successor["status"] == "queued"
    assert successor["dependency_blocked_reason"] is None
    head = scheduler.head_estimate()
    assert head["head"]["job_id"] == "successor"
    assert head["earliest_start_in_seconds"] == pytest.approx(10)

    # The ordinary backfill rules now apply around that ready head: a short
    # job that finishes before t+10 runs, a longer one does not.
    scheduler.submit_job("short", 2, 4)
    scheduler.submit_job("long", 2, 30)
    assert scheduler.get_job("short")["status"] == "running"
    assert scheduler.get_job("long")["status"] == "queued"
    assert scheduler.head_estimate()["earliest_start_in_seconds"] == (
        pytest.approx(10)
    )

    # When the protected head finally starts, the queue continues normally.
    scheduler.tick()
    scheduler.clock.advance(4)
    scheduler.tick()
    scheduler.clock.advance(6)
    scheduler.tick()
    assert scheduler.get_job("successor")["status"] == "running"


def test_dependencies_survive_restart(db_path, clock):
    first = Scheduler(Store(db_path), clock=clock)
    first.configure_node("n1", 2)
    first.submit_jobs(
        [
            {"job_id": "a", "required_slots": 2, "max_duration_seconds": 10},
            {"job_id": "b", "required_slots": 2,
             "max_duration_seconds": 10, "depends_on": ["a"]},
        ]
    )
    assert first.get_job("b")["status"] == "queued"

    restarted = Scheduler(Store(db_path), clock=clock)
    view = restarted.get_job("b")
    assert view["depends_on"] == ["a"]
    assert view["status"] == "queued"
    assert view["dependency_blocked_reason"] == "waiting_for_prerequisites"

    restarted.release_job("a")
    assert restarted.get_job("b")["status"] == "running"


def test_unsatisfied_dependency_cannot_be_forced_running(scheduler):
    scheduler.configure_node("n1", 2)
    scheduler.submit_jobs(
        [
            {"job_id": "a", "required_slots": 2, "max_duration_seconds": 10},
            {"job_id": "b", "required_slots": 1,
             "max_duration_seconds": 10, "depends_on": ["a"]},
        ]
    )
    conn = scheduler.store._connect()
    try:
        import sqlite3

        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(
                "UPDATE jobs SET status = 'running', assigned_node = 'n1',"
                " started_at_us = 1, expires_at_us = 2 WHERE job_id = 'b'"
            )
    finally:
        conn.close()


def test_concurrent_release_and_tick_keep_dependency_state_consistent(db_path, clock):
    scheduler = Scheduler(Store(db_path), clock=clock)
    scheduler.configure_node("n1", 2)
    scheduler.submit_jobs(
        [
            {"job_id": "a", "required_slots": 2, "max_duration_seconds": 5},
            {"job_id": "b", "required_slots": 2,
             "max_duration_seconds": 5, "depends_on": ["a"]},
            {"job_id": "c", "required_slots": 1,
             "max_duration_seconds": 5, "depends_on": ["b"]},
        ]
    )
    errors: list[BaseException] = []

    def ticker():
        local = Scheduler(Store(db_path), clock=clock)
        try:
            for _ in range(20):
                local.tick()
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    def releaser():
        local = Scheduler(Store(db_path), clock=clock)
        try:
            local.release_job("a")
        except BaseException:  # pragma: no cover - may lose the race
            pass

    threads = [threading.Thread(target=ticker) for _ in range(5)]
    threads.append(threading.Thread(target=releaser))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors

    assert scheduler.get_job("a")["status"] in {"completed", "expired"}
    # A successor only ever runs after its prerequisite completed, and while
    # running it reports its edges but no active blockage.
    for job_id in ("b", "c"):
        view = scheduler.get_job(job_id)
        if view["status"] == "running":
            assert view["dependency_blocked_reason"] is None
            for dep in view["depends_on"]:
                assert scheduler.get_job(dep)["status"] == "completed"
    node = scheduler.list_nodes()[0]
    assert node["used_slots"] <= node["capacity"]


# ---------------------------------------------------------------------------
# HTTP surface
# ---------------------------------------------------------------------------


def test_batch_endpoint_is_in_openapi(api):
    schema = api.get("/openapi.json").json()
    assert "/jobs/batch" in schema["paths"]
    view = schema["components"]["schemas"]["JobView"]["properties"]
    assert "depends_on" in view
    assert "dependency_blocked_reason" in view


def test_batch_validation_error_for_empty_batch(api):
    assert submit_batch(api, []).status_code == 422


def test_single_job_can_declare_dependency(api):
    configure(api, "n1", 2)
    assert api.post(
        "/jobs",
        json={"job_id": "a", "required_slots": 2, "max_duration_seconds": 10},
    ).status_code == 201
    response = api.post(
        "/jobs",
        json={
            "job_id": "b",
            "required_slots": 2,
            "max_duration_seconds": 10,
            "depends_on": ["a"],
        },
    )
    assert response.status_code == 201
    assert response.json()["status"] == "queued"
    assert response.json()["depends_on"] == ["a"]
