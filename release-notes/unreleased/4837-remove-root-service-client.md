# Release Notes for Issue #4837: Remove the root-level service-client options

## Breaking Change

### What Changed

The service client options are no longer read from the root of the configuration file. They were
deprecated in v1.7.0 in favour of the `worker.invoker` section, where they now live exclusively.

The affected keys, shown here at the root where they used to be accepted:

```toml
connect-timeout = "5s"
http-proxy = "http://proxy:3128"
no-proxy = "localhost"
initial-max-send-streams = 100
aws-profile = "my-profile"
aws-assume-role-external-id = "abc"
request-compression-threshold = "4MB"
request-identity-private-key-pem-file = "/var/secrets/key.pem"

[http-keep-alive-options]
interval = "1m"
timeout = "10s"
jitter = 0.2

[additional-request-headers]
x-example = "value"
```

### Why This Matters

These keys were flattened into the TOML root, so they had no prefix and were easy to mistake for
global settings. v1.7.0 moved them under `worker.invoker`, kept reading the old location, and
printed a warning naming the replacement for each key it found. That migration window is over.

### Impact on Users

- A configuration that still sets any of these keys at the root **keeps parsing without an error,
  but the values are ignored** and the defaults apply instead. This is silent: an old
  `connect-timeout`, `http-proxy` or `request-identity-private-key-pem-file` at the root is no
  longer in effect. Check your configuration before upgrading.
- Nothing changes for configurations that already use `worker.invoker`, which is where the
  warning in v1.7.0 told you to move these options.
- The `HTTP_PROXY`, `NO_PROXY` and `AWS_EXTERNAL_ID` environment variables keep overriding
  `http-proxy`, `no-proxy` and `aws-assume-role-external-id`, as before.

### Migration Guidance

Move the keys into the `worker.invoker` section. Most keep their names; the HTTP/2 keep-alive and
send-stream options are spelled differently there, as the table below shows:

| Old root key | New key under `worker.invoker` |
| --- | --- |
| `connect-timeout` | `connect-timeout` |
| `http-proxy` | `http-proxy` |
| `no-proxy` | `no-proxy` |
| `aws-profile` | `aws-profile` |
| `aws-assume-role-external-id` | `aws-assume-role-external-id` |
| `request-compression-threshold` | `request-compression-threshold` |
| `request-identity-private-key-pem-file` | `request-identity-private-key-pem-file` |
| `initial-max-send-streams` | `http2-initial-max-send-streams` |
| `http-keep-alive-options.interval` | `http2-keep-alive-interval` |
| `http-keep-alive-options.timeout` | `http2-keep-alive-timeout` |
| `http-keep-alive-options.jitter` | `http2-keep-alive-jitter` |
| `additional-request-headers` | `additional-request-headers` |

The keep-alive options are no longer a nested table; they sit directly under `[worker.invoker]`.

```toml
[worker.invoker]
connect-timeout = "5s"
http-proxy = "http://proxy:3128"
no-proxy = "localhost"
http2-initial-max-send-streams = 100
http2-keep-alive-interval = "1m"
http2-keep-alive-timeout = "10s"
http2-keep-alive-jitter = 0.2
aws-profile = "my-profile"
aws-assume-role-external-id = "abc"
request-compression-threshold = "4MB"
request-identity-private-key-pem-file = "/var/secrets/key.pem"

[worker.invoker.additional-request-headers]
x-example = "value"
```

If you ran v1.7.0 or later and your configuration did not produce a deprecation warning on
startup, there is nothing to do.

### Related Issues

- #4837: deprecate root-level service-client options in favor of worker.invoker.service-client
