"""End-to-end tests against real service processes on ephemeral ports."""

from __future__ import annotations

import time


ZERO_FAULT = {"slow_response_ms": 0, "drop_receipt_ms": 0}


def _assert_free(stack) -> None:
    """Both seats are idle, regardless of any fault-injection settings."""
    summary = stack.seat_summary()
    for feature in ("synthesis", "timing"):
        assert summary[feature]["occupied"] == 0, summary
        assert summary[feature]["available"] == 1, summary
        assert summary[feature]["holders"] == [], summary


def test_seats_endpoint_reports_both_services(stack):
    view = stack.seats()
    assert view["all_reachable"] is True
    assert set(view["services"]) == {"synthesis", "timing"}
    assert view["total_capacity"] == 2
    assert view["total_occupied"] == 0
    for feature in ("synthesis", "timing"):
        service = view["services"][feature]
        assert service["capacity"] == 1
        assert service["occupied"] == 0
        assert service["available"] == 1
        assert service["service_id"] == feature


def test_job_acquires_both_seats_builds_and_returns_them(stack):
    created = stack.create_job(["synthesis", "timing"])
    job_id = created["job_id"]

    job = stack.wait_terminal(job_id)
    assert job["status"] == "succeeded", job
    assert job["failure"] is None
    assert job["acquisition"]["synthesis"]["outcome"] == "granted"
    assert job["acquisition"]["timing"]["outcome"] == "granted"
    assert job["build"]["started"] is True
    assert job["build"]["exit_code"] == 0
    assert "succeeded" in job["build"]["log"]
    assert job["cleanup"]["ok"] is True
    assert job["cleanup"]["remaining_after_recover"] == {"synthesis": 0, "timing": 0}
    _assert_free(stack)


def test_each_single_feature_job_only_touches_its_service(stack):
    synthesis_job = stack.create_job(["synthesis"])
    timing_job = stack.create_job(["timing"])

    synthesis = stack.wait_terminal(synthesis_job["job_id"])
    timing = stack.wait_terminal(timing_job["job_id"])

    assert synthesis["status"] == "succeeded"
    assert timing["status"] == "succeeded"
    assert list(synthesis["acquisition"]) == ["synthesis"]
    assert list(timing["acquisition"]) == ["timing"]
    assert synthesis["cleanup"]["services"] == ["synthesis"]
    assert timing["cleanup"]["services"] == ["timing"]


def test_jobs_hold_both_seats_for_the_whole_build(stack):
    job = stack.create_job(["synthesis", "timing"])
    stack.wait_status(job["job_id"], "building")
    summary = stack.seat_summary()
    for feature in ("synthesis", "timing"):
        assert summary[feature]["occupied"] == 1
        assert summary[feature]["holders"] == [job["job_id"]]

    finished = stack.wait_terminal(job["job_id"])
    assert finished["status"] == "succeeded"
    assert finished["cleanup"]["ok"] is True
    _assert_free(stack)


def test_second_job_is_refused_while_first_holds_seats(stack):
    first = stack.create_job(["synthesis", "timing"])
    stack.wait_status(first["job_id"], "building")

    second = stack.create_job(["synthesis", "timing"])
    result = stack.wait_terminal(second["job_id"], timeout=10)

    assert result["status"] == "failed"
    assert result["failure"]["stage"] == "acquire"
    assert result["failure"]["reason"] == "seat_unavailable"
    assert result["failure"]["service"] == "synthesis"
    assert result["failure"]["http_status"] == 409
    assert result["build"]["started"] is False
    assert result["cleanup"]["ok"] is True

    # The refused job must not have disturbed the incumbent's seats.
    summary = stack.seat_summary()
    assert summary["synthesis"]["holders"] == [first["job_id"]]
    assert summary["timing"]["holders"] == [first["job_id"]]

    finished = stack.wait_terminal(first["job_id"])
    assert finished["status"] == "succeeded"
    _assert_free(stack)


def test_concurrent_both_feature_jobs_serialize_without_deadlock(stack):
    jobs = [stack.create_job(["synthesis", "timing"]) for _ in range(4)]
    results = [stack.wait_terminal(job["job_id"], timeout=40) for job in jobs]

    # Exactly one holds both seats and builds; the others are refused cleanly
    # and never end up deadlocked with a single seat each.
    assert [result["status"] for result in results].count("succeeded") >= 1
    for result in results:
        if result["status"] == "succeeded":
            assert result["cleanup"]["ok"] is True
            assert result["cleanup"]["remaining_after_recover"] == {
                "synthesis": 0,
                "timing": 0,
            }
        else:
            assert result["failure"]["reason"] == "seat_unavailable"
            assert result["build"]["started"] is False
            assert result["cleanup"]["ok"] is True

    _assert_free(stack)


def test_single_feature_jobs_run_concurrently_on_different_seats(stack):
    synthesis = stack.create_job(["synthesis"])
    timing = stack.create_job(["timing"])

    stack.wait_status(synthesis["job_id"], "building")
    stack.wait_status(timing["job_id"], "building")
    summary = stack.seat_summary()
    assert summary["synthesis"]["holders"] == [synthesis["job_id"]]
    assert summary["timing"]["holders"] == [timing["job_id"]]

    assert stack.wait_terminal(synthesis["job_id"])["status"] == "succeeded"
    assert stack.wait_terminal(timing["job_id"])["status"] == "succeeded"
    _assert_free(stack)


def test_slow_synthesis_does_not_block_timing_job(stack_factory):
    # Acquire timeout is longer than the injected delay so the blocked job
    # eventually succeeds; build is short so timing frees up quickly.
    stack = stack_factory(acquire_timeout=6.0, build_seconds=0.5)
    stack.set_fault("synthesis", slow_response_ms=3000)
    blocked = stack.create_job(["synthesis", "timing"])
    independent = stack.create_job(["timing"])

    # The job that only needs the fast, free seat starts building immediately
    # while the both-seat job is still waiting for the slow synthesis reply.
    stack.wait_status(independent["job_id"], "building", timeout=5)
    waiting = stack.get_job(blocked["job_id"])
    assert waiting["status"] == "acquiring"
    assert "timing" not in waiting["acquisition"]

    done = stack.wait_terminal(independent["job_id"], timeout=15)
    assert done["status"] == "succeeded"
    assert done["build"]["started"] is True

    blocked_done = stack.wait_terminal(blocked["job_id"], timeout=15)
    assert blocked_done["status"] == "succeeded", blocked_done
    assert blocked_done["acquisition"]["synthesis"]["latency_ms"] >= 2500
    # The first job released its timing seat, so the both-seat job got it.
    assert blocked_done["acquisition"]["timing"]["outcome"] == "granted"
    _assert_free(stack)


def test_slow_timing_times_out_and_returns_both_seats(stack_factory):
    # synthesis is granted first, then timing is too slow to answer.  Both
    # seats borrowed in this attempt must be returned.
    stack = stack_factory(acquire_timeout=2.0)
    stack.set_fault("timing", slow_response_ms=6000)
    job = stack.create_job(["synthesis", "timing"])
    result = stack.wait_terminal(job["job_id"], timeout=20)

    assert result["status"] == "failed", result
    assert result["failure"]["stage"] == "acquire"
    assert result["failure"]["reason"] in {"receipt_timeout", "license_unavailable"}
    assert result["failure"]["service"] == "timing"
    assert result["build"]["started"] is False
    assert result["acquisition"]["synthesis"]["outcome"] == "granted"

    cleanup = result["cleanup"]
    assert cleanup["ok"] is True
    assert cleanup["verified_absent"] is True
    assert cleanup["remaining_after_recover"] == {"synthesis": 0, "timing": 0}
    assert cleanup["released_tokens"]["synthesis"]["released"] is True
    assert stack.direct_leases("synthesis", job["job_id"]) == []

    # The slow service commits its seat before replying; after the delayed
    # reply finally lands the seat must still be gone.
    time.sleep(4.5)
    _assert_free(stack)


def test_lost_receipt_is_recovered_and_job_never_starts(stack_factory):
    # synthesis is granted, then timing commits the seat but never returns its
    # receipt.  The job must not start and both seats must be recovered.
    stack = stack_factory(acquire_timeout=3.0)
    stack.set_fault("timing", drop_receipt_ms=8000)
    job = stack.create_job(["synthesis", "timing"])

    stack.wait_occupied("timing", 1, timeout=5)
    result = stack.wait_terminal(job["job_id"], timeout=15)

    assert result["status"] == "failed", result
    assert result["failure"]["stage"] == "acquire"
    assert result["failure"]["reason"] == "receipt_timeout"
    assert result["build"]["started"] is False

    cleanup = result["cleanup"]
    assert cleanup["ok"] is True
    assert cleanup["verified_absent"] is True
    assert cleanup["remaining_after_recover"] == {"synthesis": 0, "timing": 0}
    # synthesis has a token; the leaked timing grant has none and is recovered
    # by holder id.
    assert cleanup["released_tokens"]["synthesis"]["released"] is True
    assert cleanup["recovered"]["timing"] >= 1
    assert stack.direct_leases("synthesis", job["job_id"]) == []
    assert stack.direct_leases("timing", job["job_id"]) == []
    _assert_free(stack)


def test_late_lost_receipt_reply_does_not_resurrect_a_seat(stack_factory):
    stack = stack_factory(acquire_timeout=1.0)
    stack.set_fault("synthesis", drop_receipt_ms=4000)
    # The license process sleeps 4s before its 504; the booking client gives
    # up at ~1s, recovers the holder, and the late reply lands on nothing.
    job = stack.create_job(["synthesis"])
    result = stack.wait_terminal(job["job_id"], timeout=15)
    assert result["status"] == "failed"
    assert result["cleanup"]["ok"] is True
    assert result["cleanup"]["remaining_after_recover"] == {"synthesis": 0}

    time.sleep(4.5)
    assert stack.seat_summary()["synthesis"]["occupied"] == 0
    assert stack.direct_leases("synthesis", job["job_id"]) == []


def test_denied_second_service_rolls_back_the_first_seat(stack):
    # Busy the *second* service in acquisition order so this job is granted
    # synthesis first and is then refused timing; the synthesis seat must be
    # returned.
    timing_incumbent = stack.create_job(["timing"])
    stack.wait_status(timing_incumbent["job_id"], "building")

    third = stack.create_job(["synthesis", "timing"])
    rolled_back = stack.wait_terminal(third["job_id"], timeout=10)
    assert rolled_back["status"] == "failed"
    assert rolled_back["failure"]["service"] == "timing"
    assert rolled_back["build"]["started"] is False
    assert rolled_back["acquisition"]["synthesis"]["outcome"] == "granted"
    assert rolled_back["acquisition"]["timing"]["outcome"] == "denied"
    assert rolled_back["cleanup"]["released_tokens"]["synthesis"]["released"] is True
    assert rolled_back["cleanup"]["remaining_after_recover"] == {
        "synthesis": 0,
        "timing": 0,
    }
    summary = stack.seat_summary()
    assert summary["synthesis"]["occupied"] == 0
    assert summary["timing"]["holders"] == [timing_incumbent["job_id"]]
    assert stack.direct_leases("synthesis", third["job_id"]) == []

    stack.wait_terminal(timing_incumbent["job_id"])
    _assert_free(stack)


def test_failing_sample_build_still_returns_seats(stack_factory):
    stack = stack_factory(booking_env={"SAMPLE_BUILD_EXIT_CODE": "3"}, build_seconds=0.5)
    job = stack.create_job(["synthesis", "timing"])
    result = stack.wait_terminal(job["job_id"])
    assert result["status"] == "failed"
    assert result["failure"]["stage"] == "build"
    assert result["failure"]["reason"] == "build_failed"
    assert result["build"]["exit_code"] == 3
    assert result["cleanup"]["ok"] is True
    _assert_free(stack)


def test_unknown_feature_is_rejected_before_any_seat_is_touched(stack):
    response = stack.client.post(
        f"{stack.booking_url}/jobs", json={"features": ["synthesis", "place_and_route"]}
    )
    assert response.status_code == 422
    assert stack.seats()["total_occupied"] == 0


def test_job_status_and_seat_audit_are_queryable_by_the_operator(stack):
    job = stack.create_job(["synthesis", "timing"], name="night-shift-42")
    stack.wait_status(job["job_id"], "building")

    detail = stack.get_job(job["job_id"])
    assert detail["name"] == "night-shift-42"
    assert detail["status"] == "building"
    assert detail["build"]["started"] is True
    assert detail["build"]["pid"] is not None
    event_names = [event["event"] for event in detail["events"]]
    assert "all_seats_acquired" in event_names

    listed = stack.client.get(f"{stack.booking_url}/jobs", params={"status": "building"})
    assert listed.status_code == 200
    ids = [item["job_id"] for item in listed.json()["jobs"]]
    assert job["job_id"] in ids

    audit = stack.seats()
    for feature in ("synthesis", "timing"):
        holders = [seat["holder_id"] for seat in audit["services"][feature]["seats"]]
        assert holders == [job["job_id"]]
        assert audit["services"][feature]["seats"][0]["job_id"] == job["job_id"]

    stack.wait_terminal(job["job_id"])
    assert stack.get_job(job["job_id"])["build"]["exit_code"] == 0
    _assert_free(stack)


def test_unreachable_license_service_is_reported_and_other_service_still_usable(stack):
    # Stop synthesis and start a job that only needs timing: it should work.
    synthesis_proc = stack.procs[0]
    synthesis_proc.terminate()
    synthesis_proc.wait(timeout=5)

    timing_job = stack.create_job(["timing"])
    result = stack.wait_terminal(timing_job["job_id"], timeout=15)
    assert result["status"] == "succeeded"

    broken_job = stack.create_job(["synthesis"])
    broken = stack.wait_terminal(broken_job["job_id"], timeout=15)
    assert broken["status"] == "failed"
    assert broken["failure"]["reason"] == "license_unavailable"
    assert broken["build"]["started"] is False
    audit = stack.seats()
    assert audit["all_reachable"] is False
    assert audit["services"]["timing"]["reachable"] is True


def test_booking_service_returns_404_for_unknown_job(stack):
    response = stack.client.get(f"{stack.booking_url}/jobs/job-does-not-exist")
    assert response.status_code == 404


def test_shutdown_mid_build_stops_process_and_returns_seats(stack_factory):
    stack = stack_factory(build_seconds=30.0)
    job = stack.create_job(["synthesis", "timing"])
    stack.wait_status(job["job_id"], "building")

    booking_proc = stack.procs[2]
    booking_proc.terminate()
    booking_proc.wait(timeout=10)

    # The in-flight build is gone and both license services show the seats
    # back in stock, even though the booking process itself is down.
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        synthesized = stack.client.get(f"{stack.synthesis_url}/seats").json()
        timed = stack.client.get(f"{stack.timing_url}/seats").json()
        if synthesized["occupied"] == 0 and timed["occupied"] == 0:
            break
        time.sleep(0.1)
    assert synthesized["occupied"] == 0, synthesized
    assert timed["occupied"] == 0, timed
    assert stack.direct_leases("synthesis", job["job_id"]) == []
    assert stack.direct_leases("timing", job["job_id"]) == []
