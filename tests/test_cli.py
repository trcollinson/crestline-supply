"""The CLI's own wiring: every command dispatches through `args.run`."""

import argparse

from crestline import cli


def _commands(parser: argparse.ArgumentParser):
    """Every parser that ends in a command, with its options."""
    subparsers = [
        a for a in parser._actions if isinstance(a, argparse._SubParsersAction)
    ]
    if not subparsers:
        yield parser
    for action in subparsers:
        for child in action.choices.values():
            yield from _commands(child)


def test_no_option_overwrites_the_command_it_belongs_to():
    # `certs check --run NAME` once replaced the function main() calls with
    # the run's name, so the command died with "'str' object is not callable".
    for command in _commands(cli._parser()):
        dests = [a.dest for a in command._actions]
        assert "run" not in dests, command.prog
        assert callable(command.get_default("run")), command.prog
