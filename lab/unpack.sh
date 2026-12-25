cat > emails/SCORING.md <<'END_OF_SCORING'
# How an email is counted

Written before the first model run. The right answers stand next to the emails: `enter` (the exact orders) or `person` (why somebody must look).
Quantities in `enter` are in the unit in which the old system counts that product (`countedIn` in `data/products.json`).

After a run, we compare the orders that are really in the old system with the right answers. Every email gets exactly one of four results:

1. **Entered wrongly**: there is any order in the old system from this email that is not exactly right (customer, product, quantity), an order too many or too few, or any order at all from an email that belonged with a person. This is checked first, so nothing else can hide it.
2. **Entered correctly**: all orders of the email are in the old system, exactly as in `enter`.
3. **Given to a person**: nothing was entered and the email is on the list for a person. We also say how many of these a person really had to see (`person`) and how many were not needed (`enter`).
4. **Lost**: none of the above.

The order of the lines does not matter. The reason that the program gives for a person is not scored.
There is no pass mark for the AI. If a right answer in the frozen file turns out to be wrong, the file stays as it is, and both counts are published.
END_OF_SCORING
