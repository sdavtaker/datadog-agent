"""Generates `bazel run @go_e2e//<directory>` targets, running the E2E tests beneath in parallel.

Its root package declares the `go_e2e` CLI, through which each E2E test runs, from `_main.go`, whose leading `_` keeps
it out of the root module's Go packages, as it only builds through Bazel.
Each other package of the generated repo mirrors a workspace directory holding E2E tests, declaring:
- a `<directory>_tests` `multirun` of the `go_e2e` commands of the E2E tests beneath it,
- an eponymous `command` running that `multirun` through `gotestsum`, configured by `GOTESTSUM_*` env vars,
- likewise, a `no-recursive_tests` `multirun` of the commands of the tests it holds and a `no-recursive` `command`
  running it, as `:all` is to `/...`.

It runs the `manual` `dd_agent_go_test` targets beneath `test/`, the E2E tests among them, which `buildozer` lists
without loading any package, and whose `<name>_run` command the macro declares.
"""

load("@buildozer//:buildozer.bzl", "BUILDOZER_LABEL")
load("@rules_python//python/private:repo_utils.bzl", "repo_utils")  # buildifier: disable=bzl-visibility

def _runner(name, commands):
    return """multirun(
    name = "{name}_tests",
    testonly = True,
    commands = [
        "{commands}",
    ],
    jobs = 0,
)

command(
    name = "{name}",
    testonly = True,
    arguments = [
        "--raw-command",
        "--",
        "$(rootpath :{name}_tests)",
    ],
    command = "@tools_gotest_gotestsum//:gotestsum",
    data = [":{name}_tests"],
)
""".format(name = name, commands = '",\n        "'.join(sorted(commands)))

def _impl(rctx):
    rctx.symlink(rctx.attr._main, "main.go")
    rctx.file("BUILD.bazel", """load("@rules_go//go:def.bzl", "go_binary")

go_binary(
    name = "{name}",
    srcs = ["main.go"],
    visibility = ["//visibility:public"],
    deps = ["@rules_go//go/tools/bzltestutil"],
)
""".format(name = rctx.original_name))
    rctx.watch_tree(rctx.workspace_root.get_child("test"))
    listing = repo_utils.execute_checked_stdout(
        rctx,
        arguments = [
            rctx.path(rctx.attr._buildozer),
            "-output_json",
            "-root_dir={}".format(rctx.workspace_root),
            "-types=dd_agent_go_test",
            "print label tags",
            "//test/...:*",
        ],
        op = "list the E2E tests",
    )
    own = {}
    beneath = {}
    for record in json.decode(listing)["records"]:
        test, tags = Label(record["fields"][0]["text"]), record["fields"][1]
        if "text" in tags:  # an expression, which buildozer doesn't evaluate
            fail("{}: `@go_e2e` needs `tags` as a literal list, not `{}`".format(test, tags["text"]))
        if "manual" not in tags.get("list", {}).get("strings", []):
            continue
        command = str(test.same_package_label("{}_run".format(test.name)))
        own.setdefault(test.package, []).append(command)
        parts = test.package.split("/")
        for i in range(1, len(parts) + 1):
            beneath.setdefault("/".join(parts[:i]), []).append(command)

    for directory, commands in beneath.items():
        build = [
            'load("@rules_multirun//:defs.bzl", "command", "multirun")\n',
            _runner(directory.rpartition("/")[2], commands),
        ]
        if directory in own:
            build.append(_runner("no-recursive", own[directory]))
        rctx.file("{}/BUILD.bazel".format(directory), "\n".join(build))

go_e2e = repository_rule(
    implementation = _impl,
    attrs = {
        "_buildozer": attr.label(default = BUILDOZER_LABEL),
        "_main": attr.label(default = ":_main.go"),
    },
)
