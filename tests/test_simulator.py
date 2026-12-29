from tools.make_sample import write_sample
from tools.simulate_delivery import simulate


def data_lines(folder):
    return sorted(line for f in folder.glob("*.csv") if f.name != "schedule.csv"
                  for line in f.read_bytes().splitlines()[1:])


def test_no_row_lost_and_repeatable(tmp_path):
    src = tmp_path / "s.csv"
    write_sample(src)
    a, b = tmp_path / "a", tmp_path / "b"
    for out in (a, b):
        simulate(src, out, late_date="2022-09-01", late_bank="010")
    assert data_lines(a) == sorted(src.read_bytes().splitlines()[1:])
    assert {f.name: f.read_bytes() for f in a.iterdir()} == {f.name: f.read_bytes() for f in b.iterdir()}
    assert "2022-09-02T09:15:00Z,2022-09-01_late.csv" in (a / "schedule.csv").read_text()
