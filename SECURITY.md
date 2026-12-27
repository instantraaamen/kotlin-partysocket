# Security Policy

Please report vulnerabilities through [GitHub private vulnerability reporting](https://github.com/instantraaamen/kotlin-partysocket/security/advisories/new) rather than a public issue.

Tokens passed through `query` or `headers` are only placed on the connection request. The library does not log them or store them. The error inside `Disconnection.Failed` can contain the URL of the request, query included: log the `Disconnection` instead. An `OkHttpClient` you pass in can have a cache, cookies and interceptors that store or log requests; the default one has none.
