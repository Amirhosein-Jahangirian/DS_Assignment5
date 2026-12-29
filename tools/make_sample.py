"""Write a tiny hand-made file with the same 11 columns as HI-Small_Trans.csv."""
from pathlib import Path

HEADER = ("Timestamp,From Bank,Account,To Bank,Account,Amount Received,"
          "Receiving Currency,Amount Paid,Payment Currency,Payment Format,Is Laundering")

ROWS = [
    "2022/09/01 00:00,010,A1,020,B1,100.00,US Dollar,100.00,US Dollar,ACH,0",
    "2022/09/01 12:00,010,A1,020,B2,50.00,US Dollar,50.00,US Dollar,ACH,0",
    # two genuine payments with identical fields
    "2022/09/01 13:00,030,C1,010,A1,25.00,Euro,25.00,Euro,Cheque,0",
    "2022/09/01 13:00,030,C1,010,A1,25.00,Euro,25.00,Euro,Cheque,0",
    # different paid and received currencies
    "2022/09/01 15:00,020,B1,030,C1,90.00,Euro,100.00,US Dollar,Wire,0",
    "2022/09/01 23:59,010,A1,020,B3,10.00,US Dollar,10.00,US Dollar,ACH,0",
    "2022/09/02 00:00,010,A1,030,C1,500.00,US Dollar,500.00,US Dollar,Wire,1",
    # invalid rows, for quarantine later
    "2022/09/02 01:00,020,B1,010,A1,abc,US Dollar,abc,US Dollar,ACH,0",
    "not-a-date,020,B1,010,A1,5.00,US Dollar,5.00,US Dollar,ACH,0",
]


def write_sample(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text("\n".join([HEADER, *ROWS]) + "\n", encoding="utf-8", newline="")


if __name__ == "__main__":
    write_sample("tests/data/sample.csv")
