# Contributing

Thank you for helping out.

## Before you open a pull request

- Open an issue first for anything larger than a small fix, so the approach can be agreed on.
- Run `./gradlew build`. It needs JDK 17 or later.
- Run `scripts/integration-test.sh` when you touch the connection or the URL. It starts a PartyServer room with `wrangler dev` and needs Node.js 22.19 or later.
- Add or update tests for the behaviour you change. A fix for something that went wrong in a real app gets a test that reproduces it, in `FieldRequirementTests`.
- Add a line to the Unreleased section of `CHANGELOG.md`.

## Trying a change in an app

`./gradlew publishToMavenLocal -PsignAllPublications=false` puts the library into your local Maven repository. No signing key is needed.

## Style

- Follow the [Kotlin coding conventions](https://kotlinlang.org/docs/coding-conventions.html). Warnings are errors.
- Option names and defaults mirror PartySocket for JavaScript. Additions are marked as such in their documentation. A change in behaviour usually belongs in swift-partysocket as well.
- Write code, comments, commits and issues in English.
