import sys
from pathlib import Path


def generate(out, customers=2000):
    def emit(*fields):
        print(*fields, sep="\t", file=out)

    for nation in range(1, 26):
        emit("N", "+", nation, f"Nation {nation}")

    for customer in range(1, customers + 1):
        emit("C", "+", customer, customer % 25 + 1,
             f"Customer {customer}", "0.00", "Address", "Phone", "Comment")

    for customer in range(1, customers + 1):
        for offset in range(4):
            order = customer * 4 + offset
            day = "1994-01-01" if offset == 3 else "1993-11-01"
            emit("O", "+", order, customer, day)
            emit("L", "+", order, 1, f"{100 + order % 250}.01", "0.03", "R")
            emit("L", "+", order, 2, "25.00", "0.05", "N")
            if order % 3 == 0:
                emit("L", "=", order, 2, "25.00", "0.05", "R")
            if order % 7 == 0:
                emit("L", "-", order, 1)


with Path(sys.argv[1]).open("x", encoding="utf-8") as output:
    generate(output, int(sys.argv[2]) if len(sys.argv) > 2 else 2000)
