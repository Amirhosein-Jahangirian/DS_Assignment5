# Scoring rules v1

score = velocity + new payees + pass-through (maximum 100)

| Signal | Points | Why this threshold | Why this weight |
|---|---|---|---|
| Earlier payments in [t-24h, t), same account and payment currency | 30 x min(count / 10, 1) | 10 in a day is a burst; check against the history profile | Busy businesses also do this |
| Payees first paid in [t-24h, t) | 30 x min(count / 5, 1) | 5 new payees in a day suggests fan-out; check against the profile | Also normal for payroll and new accounts |
| Payment is 80-120% of money received in the same currency in the previous 6 h | 40 or 0 | Allows for fees and splitting; 6 h means "soon after" | Most specific of the three: money passing through |

Known limits: little history on the first days makes most payees look new; very busy accounts can
fill the queue; currencies are never converted, so cross-currency pass-through is missed.

`Is Laundering` was not used to choose these values.
