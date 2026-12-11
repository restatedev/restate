# Release Notes for Issue #5742: Tagged deployments (experimental)

## New Feature

### What Changed

With the experimental option `experimental-enable-deployment-tags`, a deployment can carry one or
more **deployment tags**, so that you can try out a new version of your services with selected
requests, such as a canary or a release candidate, before all requests use it:

- Register a deployment with a tag, and only the requests to the ingress with the header
  `x-restate-deployment-tag: <tag>` start their invocations on it. The requests without the header
  keep going to the deployment they went to.
- The calls, sends and delayed sends that a tagged invocation makes carry its tag too. When the tag
  doesn't route the called service to any deployment, they run on the deployment of the requests
  without a tag.
- A request whose tag doesn't route the service to any deployment fails with `404 Not Found`, rather
  than running on another deployment. An invalid tag fails with `400 Bad Request`: a tag has 1 to 63
  ASCII letters, digits, `.`, `_` and `-`.
- **Promote** a deployment to route the requests without a tag to it as well, for all its services.
  The tags that route to it keep doing so, so a deployment tried out with a tag takes over without a
  gap. Promoting an older deployment rolls back to it.
- **Drain** a deployment to route no new invocations to it, with or without a tag. Its invocations in
  flight keep running on it. The services whose requests without a tag went to it have no
  deployment for them until you promote or register another one.

Invocations always stay on the deployment they started on: changing the tags of a deployment only
affects new invocations. Resuming an invocation or restarting it as new on the latest deployment
picks the latest deployment for the invocation's tag.

Independently of the option, removing a deployment **without force** is now supported: the
deployment is only removed if no new invocations are routed to it, with or without a tag, and it has
no invocations in flight. Once a deployment was tagged, promoted or drained, a deployment is only
removed 5 seconds after new invocations stopped being routed to it, because it was drained or
another deployment took over its routes. Before, removing a deployment without force failed with
`501 Not Implemented`, and it still does for clients older than Admin API v6.

The Admin API version is now `v6`:

- `POST /deployments` accepts a `tag`. Registering an endpoint that is already registered with a tag
  binds the tag to the existing deployment, and returns `200 OK`.
- `PUT /deployments/{deployment}/tags/{tag}` and `DELETE /deployments/{deployment}/tags/{tag}` bind
  and unbind a tag. A deployment that nothing routes to after unbinding a tag counts as drained.
- `POST /deployments/{deployment}/promote` and `POST /deployments/{deployment}/drain`.
- Deployments report their `tags`, and whether they are `draining`.
- `DELETE /deployments/{deployment}` and `POST /deployments/bulk-delete` remove deployments without
  force as described above. The bulk deletion reports the deployments it didn't remove with the
  reason `active` or `draining`, and the ones that don't exist with `not_found`.
- `GET /services/{service}`, `GET /services/{service}/openapi`, `PATCH /services/{service}` and the
  handlers endpoints accept `?tag=<tag>`, to read or change the revision of the service that the tag
  routes to.
- A service has the same type (service, virtual object or workflow) on all its deployments that new
  invocations are routed to. Registering or tagging a deployment that breaks this fails with
  `409 Conflict` and the error code `META0018`, even with `force` or `breaking`.

The ingestion API accepts a `deployment_tag` on invocations and defaults.

The CLI has new commands and options:

- `restate deployments register <endpoint> --tag <tag>`
- `restate deployments tag <deployment_id> <tag>` and `restate deployments untag <deployment_id> <tag>`
- `restate deployments promote <deployment_id>` and `restate deployments drain <deployment_id>`
- `restate deployments list` and `restate deployments describe` show the tags of each deployment,
  and count a deployment that a tag routes to as active.
- `restate deployments remove` without `--force` lets the server check that the deployment is
  drained, so it doesn't remove a deployment that gets new invocations in the meantime.

In SQL:

- The new table `sys_service_deployment` lists, for each service, the deployment that the
  invocations without a tag go to (`tag` is `NULL`), and the one of each tag.
- `sys_deployment` has the new columns `tags` and `draining`.
- `sys_invocation_status` and `sys_invocation` have the new column `deployment_tag`. During a rolling
  upgrade, it reads as NULL on the partitions led by nodes on an older version, which don't record
  tags, rather than failing the query.

### Why This Matters

Until now, registering a deployment immediately sent all new invocations of its services to it.
Tags let you test a new deployment in production with selected requests, promote it once you trust
it, and roll back by promoting the previous deployment, without re-registering anything.

### Impact on Users

Without the option, invocations are routed exactly as before. Requests with a non-empty
`x-restate-deployment-tag` header fail with `400 Bad Request`, and tagging, promoting and draining
deployments fail with `409 Conflict`.

With the option, nothing changes until you tag, promote or drain a deployment for the first time.
From then on, the deployments that new invocations go to are recorded explicitly: registering a
deployment without a tag still routes the requests without a tag to it, but when you remove the
deployment of the requests without a tag with force, a deployment that was drained, that a tag
routes to, or that only tags ever routed to, is never picked to replace it, nor one where the
service has another type than where the tags route it.

Clients older than Admin API v6, such as older CLIs, cannot remove a deployment that a tag routes
to, even with force: they don't know about tags, so they could take it for drained. Upgrade the
client, or unbind the tags first.

### Migration Guidance

Upgrade all nodes to this version first, then enable the option on all of them:

```toml
experimental-enable-deployment-tags = true
```

Or via the environment variable `RESTATE_EXPERIMENTAL_ENABLE_DEPLOYMENT_TAGS=true`.

A partition starts recording the tag of new invocations once its leader runs on a node that has the
option, and every worker node, disabled ones included, runs v1.8.2 or newer: the leader notices
when the last worker node is upgraded, without being elected again. Tagging a deployment fails with
`409 Conflict` until every partition does so.

```shell
restate deployments register http://greeter-v2:9080 --tag canary
curl localhost:8080/Greeter/greet -H 'x-restate-deployment-tag: canary' --json '"Francesco"'
restate deployments promote <greeter-v2 deployment id>
restate deployments drain <greeter-v1 deployment id>
restate deployments remove <greeter-v1 deployment id>   # once its invocations completed
```

**Rollback:** once a deployment was tagged, promoted or drained, you cannot roll back to a version
older than v1.8.2: older versions ignore the routes and send every new invocation to the latest
revision of its service. Once a partition records tags, it cannot run on an older version either.

### Related Issues
- Issue #5742: Tagged deployments
