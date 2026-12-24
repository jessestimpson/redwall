# Instructions for agents

## VERIFIED.md

[VERIFIED.md](VERIFIED.md) lists the properties of redwall that a
mechanical check supports. Readers treat each statement in the file as
true. An agent must keep the file up to date.

Read VERIFIED.md before answering a question about the behaviour of
redwall. Cite an entry by its identifier, such as `R1`.

Update VERIFIED.md in the same commit as a change that does any of the
following:

- adds, removes or weakens a check: a TLA+ model, a TLC config, a
  simulation test, an invariant, a check at the end of a run, a planted
  defect, a unit test that the file names, or a mutation of
  `test/mutations.sh`
- changes the bound of a check, such as the constants of a config or the
  number of seeds
- makes an entry false, or makes an assumption or a limitation false
- adds a feature that no check covers, if the gap is important. See the
  rule for "Not verified" below.
- renames an invariant, a config, a test or a file that the file names
- changes the version of peace, or the options with which redwall uses
  peace. Compare the "Dependencies" section with the `VERIFIED.md` of
  peace again.

Rules for an edit of VERIFIED.md:

- Add an entry only when a check that can fail supports it, and only after
  the check has passed. Do not add an entry from an argument or from a
  reading of the code.
- Do not add an entry that only example-based tests support. An
  example-based test runs cases that a person selected, and a regression
  test that repeats one counterexample is an example-based test. Describe
  the test in docs/verification.md, "Example-based tests".
- A unit test supports an entry only if the test runs inputs from a seeded
  generator (method `GEN`), or every input within a bound. Add a mutation
  that the test rejects to `test/mutations.sh`.
- Keep "Not verified" short. Add an item only if a reader is likely to
  assume the property, and a wrong assumption can lose data, stop a cluster
  or mislead the reader about what a method covers. Add other gaps to
  docs/verification.md, "Properties without a check".
- State the method and the bound of every entry. Take the numbers from the
  check or from its recorded results.
- Do not change the identifier of an entry. Do not use the identifier of a
  removed entry for a new entry. Add the identifier of a removed entry to
  the list in "Maintenance".
- VERIFIED.md has no commit in its header. The file describes the version
  of redwall in the same commit. After a run of a check that GitHub
  Actions does not run on each push, update the "Last recorded run" column
  in "Reproduction".
- Keep README.md, docs/verification.md, docs/limitations.md and
  formal/README.md consistent with VERIFIED.md. If two of the files
  disagree, find the correct value in the code or the check, and correct
  every file.

At the end of a change to `src/`, `dst/`, `test/` or `formal/`, compare
the change with VERIFIED.md and state whether the file needed an edit.
