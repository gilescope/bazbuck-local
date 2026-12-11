# One action writing SIZE deterministic bytes unique to `seed`. A bare
# ctx.actions.run (not genrule): genrules only upload to the action cache when
# local_only/prefer_local, and those attrs vary across prelude versions.

def _blob_impl(ctx: AnalysisContext) -> list[Provider]:
    out = ctx.actions.declare_output(ctx.label.name)
    script = 'yes "$1" | head -c "$2" > "$3"'
    ctx.actions.run(
        cmd_args(["sh", "-c", script, "sh", ctx.attrs.seed, str(ctx.attrs.size), out.as_output()]),
        category = "blob",
        allow_cache_upload = True,
    )
    return [DefaultInfo(default_output = out)]

blob = rule(
    impl = _blob_impl,
    attrs = {
        "seed": attrs.string(),
        "size": attrs.int(),
    },
)

# Chain link: like `blob`, but its command reads the previous link's output,
# so its action key - and cache lookup - waits on the previous action. Worst
# case for per-RPC latency: lookups are strictly serial.
def _link_impl(ctx: AnalysisContext) -> list[Provider]:
    out = ctx.actions.declare_output(ctx.label.name)
    prev = ctx.attrs.prev[DefaultInfo].default_outputs[0] if ctx.attrs.prev else None
    script = '{ [ -n "$4" ] && head -c 64 "$4"; yes "$1"; } | head -c "$2" > "$3"'
    ctx.actions.run(
        cmd_args(["sh", "-c", script, "sh", ctx.attrs.seed, str(ctx.attrs.size), out.as_output(), prev or ""]),
        category = "link",
        allow_cache_upload = True,
    )
    return [DefaultInfo(default_output = out)]

link = rule(
    impl = _link_impl,
    attrs = {
        "prev": attrs.option(attrs.dep(), default = None),
        "seed": attrs.string(),
        "size": attrs.int(),
    },
)
