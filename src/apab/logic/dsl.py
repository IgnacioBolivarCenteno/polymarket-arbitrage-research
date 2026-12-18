"""The APAB constraint DSL.

A relationship's logic is written as one boolean constraint per line over market aliases.
Each alias means "this market resolves YES". Every feasible joint resolution of the markets
must satisfy every constraint. Grammar (keywords and function names are case-insensitive,
aliases are case-sensitive)::

    expr    := iff
    iff     := implies ( ("<->" | "==") implies )?     # not chainable without parentheses
    implies := or ( "->" implies )?                    # right-associative
    or      := and ( ("or" | "|") and )*
    and     := not ( ("and" | "&") not )*
    not     := ("not" | "!") not | atom
    atom    := "true" | "false" | IDENT | FUNC "(" expr ("," expr)* ")" | "(" expr ")"
    FUNC    := exactly_one | at_most_one | at_least_one | all | none | implies | iff | xor

``#`` starts a comment that runs to the end of the line.

Example::

    at_most_one(TRUMP, VANCE, NEWSOM)        # candidates in one negRisk event
    REP <-> (TRUMP or VANCE)                 # "Republican wins" iff a Republican candidate wins
    implies(WIN_BY_5, WIN)                   # winning by 5+ points implies winning

Evaluation is three-valued (True / False / None = unknown) so that partially assigned worlds
can be pruned during enumeration (see ``apab.logic.states``).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

Tri = bool | None

KEYWORDS = frozenset({"and", "or", "not", "true", "false"})
FUNCTIONS = frozenset(
    {"exactly_one", "at_most_one", "at_least_one", "all", "none", "implies", "iff", "xor"}
)
RESERVED = KEYWORDS | FUNCTIONS
ALIAS_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class DSLError(ValueError):
    """Raised for any syntax or validation error in a constraint."""


# --------------------------------------------------------------------------------------
# AST
# --------------------------------------------------------------------------------------


class Node:
    __slots__ = ()


@dataclass(frozen=True, slots=True)
class Var(Node):
    name: str


@dataclass(frozen=True, slots=True)
class Const(Node):
    value: bool


@dataclass(frozen=True, slots=True)
class Not(Node):
    arg: Node


@dataclass(frozen=True, slots=True)
class And(Node):
    args: tuple[Node, ...]


@dataclass(frozen=True, slots=True)
class Or(Node):
    args: tuple[Node, ...]


@dataclass(frozen=True, slots=True)
class Implies(Node):
    a: Node
    b: Node


@dataclass(frozen=True, slots=True)
class Iff(Node):
    a: Node
    b: Node


@dataclass(frozen=True, slots=True)
class Xor(Node):
    a: Node
    b: Node


@dataclass(frozen=True, slots=True)
class ExactlyOne(Node):
    args: tuple[Node, ...]


@dataclass(frozen=True, slots=True)
class AtMostOne(Node):
    args: tuple[Node, ...]


# --------------------------------------------------------------------------------------
# Tokenizer
# --------------------------------------------------------------------------------------

_TOKEN_RE = re.compile(
    r"""
    (?P<ws>\s+)
  | (?P<comment>\#[^\n]*)
  | (?P<op><->|==|->|\||&|!|\(|\)|,)
  | (?P<ident>[A-Za-z_][A-Za-z0-9_]*)
    """,
    re.VERBOSE,
)


@dataclass(frozen=True, slots=True)
class _Tok:
    kind: str  # "op" | "ident" | "eof"
    text: str
    pos: int


def _tokenize(text: str) -> list[_Tok]:
    toks: list[_Tok] = []
    pos = 0
    while pos < len(text):
        m = _TOKEN_RE.match(text, pos)
        if not m:
            raise DSLError(f"unexpected character {text[pos]!r} at position {pos} in {text!r}")
        kind = m.lastgroup
        if kind == "op":
            toks.append(_Tok("op", m.group(), pos))
        elif kind == "ident":
            toks.append(_Tok("ident", m.group(), pos))
        pos = m.end()
    toks.append(_Tok("eof", "", len(text)))
    return toks


# --------------------------------------------------------------------------------------
# Parser (recursive descent)
# --------------------------------------------------------------------------------------


class _Parser:
    def __init__(self, text: str):
        self.text = text
        self.toks = _tokenize(text)
        self.i = 0

    # helpers ---------------------------------------------------------------------
    def peek(self) -> _Tok:
        return self.toks[self.i]

    def next(self) -> _Tok:
        tok = self.toks[self.i]
        self.i += 1
        return tok

    def at_op(self, *ops: str) -> bool:
        t = self.peek()
        return t.kind == "op" and t.text in ops

    def at_word(self, *words: str) -> bool:
        t = self.peek()
        return t.kind == "ident" and t.text.lower() in words

    def expect_op(self, op: str) -> None:
        t = self.next()
        if t.kind != "op" or t.text != op:
            got = t.text or "end of input"
            raise DSLError(f"expected {op!r} at position {t.pos} but found {got!r} in {self.text!r}")

    def error(self, msg: str) -> DSLError:
        return DSLError(f"{msg} at position {self.peek().pos} in {self.text!r}")

    # grammar ---------------------------------------------------------------------
    def parse(self) -> Node:
        if self.peek().kind == "eof":
            raise DSLError(f"empty constraint: {self.text!r}")
        node = self.parse_iff()
        if self.peek().kind != "eof":
            raise self.error(f"unexpected token {self.peek().text!r}")
        return node

    def parse_iff(self) -> Node:
        left = self.parse_implies()
        if self.at_op("<->", "=="):
            self.next()
            right = self.parse_implies()
            if self.at_op("<->", "=="):
                raise self.error("chained '<->' is ambiguous; add parentheses")
            return Iff(left, right)
        return left

    def parse_implies(self) -> Node:
        left = self.parse_or()
        if self.at_op("->"):
            self.next()
            return Implies(left, self.parse_implies())
        return left

    def parse_or(self) -> Node:
        args = [self.parse_and()]
        while self.at_op("|") or self.at_word("or"):
            self.next()
            args.append(self.parse_and())
        return args[0] if len(args) == 1 else Or(tuple(args))

    def parse_and(self) -> Node:
        args = [self.parse_not()]
        while self.at_op("&") or self.at_word("and"):
            self.next()
            args.append(self.parse_not())
        return args[0] if len(args) == 1 else And(tuple(args))

    def parse_not(self) -> Node:
        if self.at_op("!") or self.at_word("not"):
            self.next()
            return Not(self.parse_not())
        return self.parse_atom()

    def parse_atom(self) -> Node:
        t = self.peek()
        if t.kind == "op" and t.text == "(":
            self.next()
            node = self.parse_iff()
            self.expect_op(")")
            return node
        if t.kind != "ident":
            got = t.text or "end of input"
            raise self.error(f"expected an alias, constant, function or '(' but found {got!r}")
        word = t.text.lower()
        if word in ("true", "false"):
            self.next()
            return Const(word == "true")
        if word in ("and", "or", "not"):
            raise self.error(f"unexpected keyword {t.text!r}")
        if word in FUNCTIONS:
            self.next()
            if not self.at_op("("):
                raise self.error(f"function {t.text!r} must be followed by '('")
            self.next()
            args = [self.parse_iff()]
            while self.at_op(","):
                self.next()
                args.append(self.parse_iff())
            self.expect_op(")")
            return _make_function(word, args, self.text)
        self.next()
        return Var(t.text)


def _make_function(name: str, args: list[Node], text: str) -> Node:
    if name in ("implies", "iff", "xor"):
        if len(args) != 2:
            raise DSLError(f"{name}() takes exactly 2 arguments, got {len(args)} in {text!r}")
        return {"implies": Implies, "iff": Iff, "xor": Xor}[name](args[0], args[1])
    if name == "exactly_one":
        return ExactlyOne(tuple(args))
    if name == "at_most_one":
        return AtMostOne(tuple(args))
    if name in ("at_least_one",):
        return args[0] if len(args) == 1 else Or(tuple(args))
    if name == "all":
        return args[0] if len(args) == 1 else And(tuple(args))
    if name == "none":
        return Not(args[0] if len(args) == 1 else Or(tuple(args)))
    raise DSLError(f"unknown function {name!r}")  # pragma: no cover - guarded by FUNCTIONS


# --------------------------------------------------------------------------------------
# Public API
# --------------------------------------------------------------------------------------


def strip_comment(line: str) -> str:
    return line.split("#", 1)[0].strip()


def parse_constraint(text: str) -> Node:
    """Parse one constraint. Raises DSLError on any syntax error, and on nesting too deep for
    the recursive parser (a malformed input, never a crash of the caller)."""
    try:
        return _Parser(text).parse()
    except RecursionError:
        raise DSLError("constraint is nested too deeply") from None


def parse_constraints(lines: Iterable[str]) -> list[Node]:
    """Parse many constraints; blank and comment-only lines are skipped.

    A single string containing newlines is accepted too.
    """
    if isinstance(lines, str):
        lines = lines.splitlines()
    out: list[Node] = []
    for raw in lines:
        if not strip_comment(raw):
            continue
        out.append(parse_constraint(raw))
    return out


def variables(node: Node) -> set[str]:
    """All aliases referenced by ``node``."""
    out: set[str] = set()
    stack = [node]
    while stack:
        n = stack.pop()
        if isinstance(n, Var):
            out.add(n.name)
        elif isinstance(n, Not):
            stack.append(n.arg)
        elif isinstance(n, And | Or | ExactlyOne | AtMostOne):
            stack.extend(n.args)
        elif isinstance(n, Implies | Iff | Xor):
            stack.extend((n.a, n.b))
    return out


def node_count(node: Node) -> int:
    """Number of nodes in ``node``: an upper bound on the nodes one ``evaluate`` call visits."""
    out = 0
    stack = [node]
    while stack:
        n = stack.pop()
        out += 1
        if isinstance(n, Not):
            stack.append(n.arg)
        elif isinstance(n, And | Or | ExactlyOne | AtMostOne):
            stack.extend(n.args)
        elif isinstance(n, Implies | Iff | Xor):
            stack.extend((n.a, n.b))
    return out


def validate_aliases(aliases: Sequence[str]) -> None:
    """Raise DSLError if any alias is malformed, reserved, or duplicated."""
    seen: set[str] = set()
    for a in aliases:
        if not ALIAS_RE.match(a):
            raise DSLError(f"invalid alias {a!r}: use letters, digits and '_' (not starting with a digit)")
        if a.lower() in RESERVED:
            raise DSLError(f"alias {a!r} is a reserved word")
        if a in seen:
            raise DSLError(f"duplicate alias {a!r}")
        seen.add(a)


def validate_constraints(lines: Iterable[str], aliases: Sequence[str]) -> list[Node]:
    """Parse constraints and check that they only reference declared aliases."""
    validate_aliases(aliases)
    nodes = parse_constraints(lines)
    if not nodes:
        raise DSLError("a relationship needs at least one constraint")
    declared = set(aliases)
    for node in nodes:
        unknown = variables(node) - declared
        if unknown:
            raise DSLError(f"constraint {to_text(node)!r} references undeclared aliases: {sorted(unknown)}")
    return nodes


def evaluate(node: Node, assignment: Mapping[str, Tri]) -> Tri:
    """Three-valued evaluation. Missing / None aliases are unknown."""
    if isinstance(node, Var):
        return assignment.get(node.name)
    if isinstance(node, Const):
        return node.value
    if isinstance(node, Not):
        v = evaluate(node.arg, assignment)
        return None if v is None else not v
    if isinstance(node, And):
        unknown = False
        for a in node.args:
            v = evaluate(a, assignment)
            if v is False:
                return False
            if v is None:
                unknown = True
        return None if unknown else True
    if isinstance(node, Or):
        unknown = False
        for a in node.args:
            v = evaluate(a, assignment)
            if v is True:
                return True
            if v is None:
                unknown = True
        return None if unknown else False
    if isinstance(node, Implies):
        a = evaluate(node.a, assignment)
        if a is False:
            return True
        b = evaluate(node.b, assignment)
        if b is True:
            return True
        if a is True and b is False:
            return False
        return None
    if isinstance(node, Iff | Xor):
        a = evaluate(node.a, assignment)
        if a is None:
            return None
        b = evaluate(node.b, assignment)
        if b is None:
            return None
        return (a == b) if isinstance(node, Iff) else (a != b)
    if isinstance(node, ExactlyOne | AtMostOne):
        n_true = 0
        n_unknown = 0
        for a in node.args:
            v = evaluate(a, assignment)
            if v is True:
                n_true += 1
                if n_true > 1:
                    return False
            elif v is None:
                n_unknown += 1
        if isinstance(node, AtMostOne):
            return True if n_true + n_unknown <= 1 else None
        if n_unknown == 0:
            return n_true == 1
        return None
    raise TypeError(f"unknown node type {type(node).__name__}")


def partition_members(node: Node) -> tuple[str, list[str]] | None:
    """If ``node`` is exactly_one / at_most_one over distinct plain aliases, return
    (kind, aliases) with kind in {"exactly_one", "at_most_one"}; otherwise None."""
    if isinstance(node, ExactlyOne | AtMostOne) and node.args and all(isinstance(a, Var) for a in node.args):
        names = [a.name for a in node.args]  # type: ignore[union-attr]
        if len(set(names)) == len(names):
            return ("exactly_one" if isinstance(node, ExactlyOne) else "at_most_one", names)
    return None


_PREC = {Iff: 1, Implies: 2, Or: 3, And: 4, Not: 5}


def to_text(node: Node) -> str:
    """Canonical text form; ``parse_constraint(to_text(n)) == n`` for every parsed node."""
    return _fmt(node, 0)


def _fmt(node: Node, parent_prec: int) -> str:
    if isinstance(node, Var):
        return node.name
    if isinstance(node, Const):
        return "true" if node.value else "false"
    if isinstance(node, ExactlyOne):
        return "exactly_one(" + ", ".join(_fmt(a, 0) for a in node.args) + ")"
    if isinstance(node, AtMostOne):
        return "at_most_one(" + ", ".join(_fmt(a, 0) for a in node.args) + ")"
    if isinstance(node, Xor):
        return f"xor({_fmt(node.a, 0)}, {_fmt(node.b, 0)})"
    if isinstance(node, Not):
        s = "not " + _fmt(node.arg, _PREC[Not])
        prec = _PREC[Not]
    elif isinstance(node, And):
        prec = _PREC[And]
        s = " and ".join(_fmt(a, prec + 1) for a in node.args)
    elif isinstance(node, Or):
        prec = _PREC[Or]
        s = " or ".join(_fmt(a, prec + 1) for a in node.args)
    elif isinstance(node, Implies):
        prec = _PREC[Implies]
        s = f"{_fmt(node.a, prec + 1)} -> {_fmt(node.b, prec)}"
    elif isinstance(node, Iff):
        prec = _PREC[Iff]
        s = f"{_fmt(node.a, prec + 1)} <-> {_fmt(node.b, prec + 1)}"
    else:  # pragma: no cover
        raise TypeError(type(node).__name__)
    return f"({s})" if prec < parent_prec else s
