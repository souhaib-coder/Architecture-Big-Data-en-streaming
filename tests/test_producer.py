import json

from producer import build_messages, split_rows, to_event

ROW = {"UDI": "7", "Product ID": "L47186", "Type": "L", "Air temperature [K]": "298.1",
       "Process temperature [K]": "308.6", "Rotational speed [rpm]": "1551", "Torque [Nm]": "42.8",
       "Tool wear [min]": "0", "Machine failure": "1", "TWF": "0", "HDF": "1", "PWF": "0",
       "OSF": "0", "RNF": "0"}


def test_to_event_types_and_no_leak():
    ev = to_event(ROW)
    assert ev["event_id"] == "00007"
    assert ev["torque"] == 42.8 and ev["rotational_speed"] == 1551 and ev["machine_failure"] == 1
    assert not {"TWF", "HDF", "PWF", "OSF", "RNF"} & ev.keys()


def test_split_80_20():
    h, l = split_rows(list(range(10000)))
    assert len(h) == 8000 and len(l) == 2000 and h[-1] + 1 == l[0]


def test_invalid_messages_break_schema():
    msgs = build_messages([ROW] * 2000, invalid_rate=0.5)
    bad = [p for _, p, ok in msgs if not ok]
    good = [p for _, p, ok in msgs if ok]
    assert 800 < len(bad) < 1200
    for p in good:
        ev = json.loads(p)
        assert isinstance(ev["torque"], float) and isinstance(ev["rotational_speed"], int)
    for p in bad:
        try:
            ev = json.loads(p)
        except json.JSONDecodeError:
            continue
        assert "torque" not in ev or ev["rotational_speed"] == "ERR"


def test_deterministic():
    ids = lambda: [(k, ok) for k, _, ok in build_messages([ROW] * 50, 0.2, seed=3)]
    assert ids() == ids()
