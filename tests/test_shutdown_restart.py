"""SIGTERM shutdown and booking-only restart drills.

These cases reproduce the incident where restarting only the booking service
left a seat that was mid-return stuck under the old job's holder, so the next
build could not acquire it.

Each test drives real uvicorn processes and real HTTP against the same
topology as ``docker compose``: two single-seat license services stay up while
the booking process receives SIGTERM (``docker compose restart booking``) and
is then replaced by a fresh booking process on the same port.
"""

from __future__ import annotations

import time


def _assert_license_holders_clear(stack, *holder_ids: str) -> None:
    for feature in ("synthesis", "timing"):
        for holder_id in holder_ids:
            leases = stack.direct_leases(feature, holder_id)
            assert leases == [], (feature, holder_id, leases)


def test_build_seconds_api_override_drives_the_sample_build(stack):
    created = stack.create_job(["synthesis"], name="override", build_seconds=0.4)
    job = stack.wait_terminal(created["job_id"], timeout=15)
    assert job["status"] == "succeeded", job
    assert job["build"]["exit_code"] == 0
    assert job["build"]["duration_seconds"] < 5.0
    assert job["cleanup"]["ok"] is True
    stack.wait_all_seats_free()


def test_sigterm_during_return_phase_drains_receipt_lost_job_and_restart_reuses_seats(
    stack_factory,
):
    # Long settle widens the window in which a SIGTERM arrives while the
    # receipt-lost job is inside its return sweep (the exact race that used
    # to abort the cleanup and leave the timing lease under the old holder).
    stack = stack_factory(
        build_seconds=30.0,
        acquire_timeout=1.0,
        cleanup_settle=2.0,
        shutdown_drain_seconds=25.0,
    )

    # Timing commits the lease, withholds the receipt for 8s and answers 504;
    # the booking gives up after 1s and runs holder recovery.
    stack.set_fault("timing", drop_receipt_ms=8000)

    # Job A: a synthesis-only build that is still running at SIGTERM.
    build_a = stack.create_job(["synthesis"], name="running-build-A", build_seconds=30.0)
    job_a = stack.wait_status(build_a["job_id"], "building", timeout=10)
    a_pid = job_a["build"]["pid"]
    assert a_pid is not None
    stack.wait_occupied("synthesis", 1)
    assert stack.license_seat_summary()["synthesis"]["holders"] == [build_a["job_id"]]

    # Job B: timing-only, receipt lost; it reaches the cleaning/return phase
    # while A is still building.
    lost_b = stack.create_job(["timing"], name="lost-receipt-B")
    job_b = stack.wait_status(lost_b["job_id"], "cleaning", timeout=15)
    assert job_b["status"] == "cleaning"

    # --- SIGTERM only the booking, exactly like compose restart ----------
    stack.signal_booking()
    exit_code = stack.wait_booking_exit(timeout=30)
    # uvicorn finishes the lifespan drain and then re-raises the captured
    # SIGTERM with the default handler, so the process exits by signal (-15);
    # what matters is that the drain completed before the process went away.
    assert exit_code in (0, -15), f"booking exited with {exit_code}"

    # The still-running build A was stopped and its process confirmed gone.
    stack.wait_pid_gone(a_pid, timeout=10)

    # Both license services (untouched by the restart) reclaimed every seat
    # belonging to the two old jobs, including B's receipt-less lease.
    free = stack.wait_license_seats_free(timeout=15)
    assert free["synthesis"]["occupied"] == 0, free
    assert free["timing"]["occupied"] == 0, free
    _assert_license_holders_clear(stack, build_a["job_id"], lost_b["job_id"])

    # The old booking's shutdown log records a completed drain and the
    # confirmed build stop; B's shielded receipt-recovery sweep reported ok.
    log_text = stack.booking_log_text()
    assert "booking shutdown drain complete" in log_text
    assert "SIGTERM build process group" in log_text
    assert (
        f"job={lost_b['job_id']} status=failed features=['timing'] "
        "failure=receipt_timeout cleanup_ok=True"
    ) in log_text

    # Clear the injected fault on the surviving license service, then start a
    # fresh booking on the same port (the replacement after compose restart).
    stack.set_fault(
        "timing",
        slow_response_ms=0,
        drop_receipt_ms=0,
        cleanup_delay_ms=0,
    )
    stack.start_booking(log_suffix="restart")
    stack._wait_healthy(timeout=20.0)

    # A new job after the booking-only restart must acquire both seats.
    new_job = stack.create_job(
        ["synthesis", "timing"], name="after-restart-C", build_seconds=0.5
    )
    done = stack.wait_terminal(new_job["job_id"], timeout=20)
    assert done["status"] == "succeeded", done
    assert done["failure"] is None
    assert done["cleanup"]["ok"] is True
    assert done["cleanup"]["remaining_after_recover"] == {
        "synthesis": 0,
        "timing": 0,
    }
    stack.wait_all_seats_free(timeout=10)


def test_stopped_build_returns_before_slow_verifying_job_during_shutdown(
    stack_factory,
):
    # Two job kinds coexist at SIGTERM with disjoint seats:
    #   A = long synthesis build that must be stopped + confirmed, then returns
    #       its fast synthesis seat;
    #   B = timing-only job whose return path is slowed on the license side
    #       (release/recover/audit each take 2.5s), so B is still returning /
    #       verifying while A is already done.
    stack = stack_factory(
        build_seconds=30.0,
        acquire_timeout=3.0,
        cleanup_settle=0.2,
        shutdown_drain_seconds=25.0,
        # The injected 2.5s cleanup delays must be answered by the booking's
        # cleanup HTTP calls rather than timing out on the 2s test default.
        booking_env={"CLEANUP_TIMEOUT_SECONDS": "10"},
    )

    stack.set_fault("timing", cleanup_delay_ms=2500)

    build_a = stack.create_job(["synthesis"], name="fast-return-A", build_seconds=30.0)
    job_a = stack.wait_status(build_a["job_id"], "building", timeout=10)
    a_pid = job_a["build"]["pid"]
    stack.wait_occupied("synthesis", 1)

    returning_b = stack.create_job(
        ["timing"], name="slow-verify-B", build_seconds=0.5
    )
    # B's short build finishes and its (slowed) cleanup has started.
    stack.wait_status(returning_b["job_id"], "cleaning", timeout=15)

    stack.signal_booking()

    # Concurrency/ordering checkpoint, queried straight from the license
    # services because the booking HTTP listener is already closing: A's
    # synthesis seat must be back in stock while B's timing seat is still held
    # by B (its delayed return sweep is in flight).
    checkpoint = None
    deadline = time.monotonic() + 12.0
    while time.monotonic() < deadline:
        summary = stack.license_seat_summary()
        if (
            summary["synthesis"]["occupied"] == 0
            and summary["timing"]["occupied"] == 1
            and summary["timing"]["holders"] == [returning_b["job_id"]]
        ):
            checkpoint = summary
            break
        time.sleep(0.05)
    assert checkpoint is not None, (
        "expected A's seat returned while B still held timing; "
        f"last summary={stack.license_seat_summary()}"
    )
    # A's build process was stopped and confirmed gone without waiting for
    # B's slow verification.
    stack.wait_pid_gone(a_pid, timeout=10)

    # The shutdown drain nevertheless waits for B's shielded sweep.
    exit_code = stack.wait_booking_exit(timeout=30)
    assert exit_code in (0, -15), f"booking exited with {exit_code}"

    free = stack.wait_license_seats_free(timeout=15)
    assert free["synthesis"]["occupied"] == 0, free
    assert free["timing"]["occupied"] == 0, free
    _assert_license_holders_clear(stack, build_a["job_id"], returning_b["job_id"])

    log_text = stack.booking_log_text()
    assert "booking shutdown drain complete" in log_text
    # B's slow sweep survived the shutdown cancellation and verified zero;
    # because its build had already exited successfully, the job record is
    # "succeeded" even though SIGTERM arrived during its return phase.
    assert (
        f"job={returning_b['job_id']} status=succeeded features=['timing'] "
        "failure=None cleanup_ok=True"
    ) in log_text

    # Restart the booking and prove the reclaimed seats are usable again.
    stack.set_fault("timing", cleanup_delay_ms=0)
    stack.start_booking(log_suffix="restart")
    stack._wait_healthy(timeout=20.0)
    fresh = stack.create_job(["timing"], name="after-ordering-restart", build_seconds=0.5)
    done = stack.wait_terminal(fresh["job_id"], timeout=20)
    assert done["status"] == "succeeded", done
    assert done["cleanup"]["ok"] is True
    stack.wait_all_seats_free(timeout=10)
