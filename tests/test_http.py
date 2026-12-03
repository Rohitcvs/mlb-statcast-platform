from pipeline.common.http import Pacer


def test_pacer_spaces_requests_by_interval():
    now = [100.0]
    slept = []

    def sleep(seconds):
        slept.append(seconds)
        now[0] += seconds

    pacer = Pacer(2.5, clock=lambda: now[0], sleep=sleep)
    pacer.wait()  # first request goes immediately
    now[0] += 1.0  # the request took one second
    pacer.wait()
    assert slept == [1.5]
