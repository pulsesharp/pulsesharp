# Contributing to PulseSharp

Thank you for your interest! PulseSharp is in early development, so the design still changes often.

## Before you start

- **Bugs and small fixes:** open a pull request.
- **New features or API changes:** open an issue first, so we can agree on the design before you write code.

## Building

You need the .NET SDK version in [`global.json`](global.json).

```bash
dotnet build
dotnet test
```

## Code style

The build enforces the style in [`.editorconfig`](.editorconfig). The main rules are:

- Braces on every `if`, `else`, `for`, `foreach`, `while` and `using`.
- Block bodies for methods, not `=>`. A property that only returns a value uses `=>`.
- Clear names instead of comments. Only the public API has comments: one short sentence each, in simple words.
- Values in SQL are `$1`, `$2`, each with its type. No `AddWithValue`.
- Keep it light: no new package dependency without discussing it in an issue first.

## Where things are

| Folder in `src/PulseSharp` | What is in it |
|---|---|
| `Setup` | `AddPulseSharp`, the settings, and what starts with the app |
| `Handlers` | Reads events, runs the handlers and saves how far they are |
| `Jobs` | Runs the jobs |
| `Control` | Retry, skip, rewind and cancel |
| `Stores` | What a store must be able to do. The stores themselves are in `src/PulseSharp.Sqlite` and `src/PulseSharp.PostgreSql` |
| `Names` | The names of events, jobs and handlers |
| `Helpers` | JSON, time limits, the log and the UI thread |

The tests are in folders with the same subjects.

## Commits and pull requests

- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/): `feat:`, `fix:`, `docs:`, `refactor:`, `test:`, `build:`, `ci:`, `chore:`.
- One topic per pull request. Pull requests are squash-merged.
- The build and all tests must pass.

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).
