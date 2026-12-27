# Changelog

All notable changes to this project are documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `PartySocket` and `ReconnectingWebSocket`, with the behaviour of swift-partysocket 0.2.1 except for `verifyConnection()` and `pongTimeout`, which OkHttp has no way to provide.
