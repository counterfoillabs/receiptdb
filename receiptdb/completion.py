"""Shell completion for `receipt` and `receipt-ee`, generated from their argparse parsers, so a new command or flag
is completed the day it exists (`tests/test_cli_ergonomics.py` checks the generated script against the parser).

What is completed: subcommands, options, an option's fixed choices (`--trust`) and a positional's (`completion bash`,
`receipt-ee tenant create`). Anywhere else (a path to ingest, `--out`, a query) the shell completes file names, since
the script offers nothing there and is registered with `-o default` (review AU-5)."""

import argparse

SHELLS = ("bash", "zsh")


def _walk(parser: argparse.ArgumentParser, path: tuple[str, ...] = ()):
    """Yield (path, subcommands and positional choices, options, options that take a value) for `path` and below."""
    heads: list[str] = []
    options: list[str] = []
    valued: list[str] = []
    children: dict[str, argparse.ArgumentParser] = {}
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            children.update(action.choices)
        elif action.option_strings:
            options.extend(o for o in action.option_strings if o.startswith("--"))
            if action.nargs in (None, 1, "+"):  # store_true is 0; "?" and "*" may be followed by anything
                valued.extend(o for o in action.option_strings if o.startswith("--"))
        elif action.choices:
            heads.extend(str(c) for c in action.choices)
    yield path, sorted(children) + sorted(set(heads)), sorted(set(options)), valued
    for name, child in children.items():
        yield from _walk(child, (*path, name))


def _choices(parser: argparse.ArgumentParser) -> dict[str, list[str]]:
    """Each option's fixed choices (`--trust`, `--mode`), keyed by option, for the values after it."""
    out: dict[str, list[str]] = {}
    for action in parser._actions:
        if action.choices and action.option_strings and not isinstance(action, argparse._SubParsersAction):
            for o in action.option_strings:
                out[o] = [str(c) for c in action.choices]
    return out


def script(parser: argparse.ArgumentParser, prog: str, shell: str = "bash") -> str:
    """The completion script for `prog`, to be sourced: `source <(receipt completion bash)`."""
    if shell not in SHELLS:
        raise ValueError(f"shell must be one of {', '.join(SHELLS)}")
    fn = "_" + prog.replace("-", "_") + "_complete"
    nodes = list(_walk(parser))
    paths = {p for p, _, _, _ in nodes}
    advance = []  # "<path>|<word>) path=..." : which word moves to which subcommand
    words = []
    valued: list[str] = []
    for path, heads, options, takes in nodes:
        key = "/".join(path)
        words.append(f'        "{key}") heads="{" ".join(heads)}" opts="{" ".join(options)}";;')
        valued.extend(o for o in takes if o not in valued)
        for w in heads:
            if (*path, w) in paths:
                advance.append(f'            "{key}|{w}") path="{"/".join((*path, w))}";;')
    values = []
    seen: set[str] = set()

    def collect(p: argparse.ArgumentParser):
        for option, found in _choices(p).items():
            if option not in seen:
                seen.add(option)
                values.append(f'        {option}) COMPREPLY=($(compgen -W "{" ".join(found)}" -- "$cur")); return;;')
        for action in p._actions:
            if isinstance(action, argparse._SubParsersAction):
                for child in action.choices.values():
                    collect(child)
    collect(parser)
    free = [o for o in valued if o not in seen]  # an option whose value is anything: the shell completes a file name
    body = "\n".join([
        f"{fn}() {{",
        '    local cur="${COMP_WORDS[COMP_CWORD]}" prev="${COMP_WORDS[COMP_CWORD-1]}" path="" heads="" opts="" w i',
        f'    local valued=" {" ".join(valued)} "',
        "    for ((i = 1; i < COMP_CWORD; i++)); do",
        '        w="${COMP_WORDS[i]}"',
        '        case "$valued" in *" $w "*) ((i++)); continue;; esac',  # an option's value is never a subcommand
        '        case "$path|$w" in',
        *advance,
        "        esac",
        "    done",
        '    case "$prev" in',
        *values,
        *([f'        {"|".join(free)}) return;;'] if free else []),
        "    esac",
        '    case "$path" in',
        *words,
        "    esac",
        '    if [[ -n "$heads" || "$cur" == -* ]]; then',
        '        COMPREPLY=($(compgen -W "$heads $opts" -- "$cur"))',
        "    fi",
        "}",
        f"complete -o default -F {fn} {prog}",
    ])
    if shell == "zsh":
        return f"autoload -U +X bashcompinit && bashcompinit\n{body}\n"
    return body + "\n"
