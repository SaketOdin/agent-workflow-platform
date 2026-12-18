"""Safe arithmetic: parse with ``ast`` and evaluate an allowlisted subset.

Never ``eval``: even with empty builtins, ``eval`` can reach dangerous objects via
attribute access (``().__class__.__mro__...``). Walking the AST and only
interpreting known node types makes everything else unrepresentable. Exponents and
magnitudes are bounded so ``9**9**9`` cannot pin a CPU or exhaust memory.
"""

from __future__ import annotations

import ast
import math
import operator
from collections.abc import Callable
from typing import ClassVar

from pydantic import Field

from app.tools.base import ToolArgs, ToolContext, ToolError, ToolPolicy

Number = int | float

_BIN_OPS: dict[type[ast.operator], Callable[[Number, Number], Number]] = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
    ast.Pow: operator.pow,
}
_UNARY_OPS: dict[type[ast.unaryop], Callable[[Number], Number]] = {
    ast.UAdd: operator.pos,
    ast.USub: operator.neg,
}
_FUNCS: dict[str, Callable[..., Number]] = {
    "sqrt": math.sqrt,
    "log": math.log,
    "log10": math.log10,
    "exp": math.exp,
    "abs": abs,
    "round": round,
    "min": min,
    "max": max,
    "floor": math.floor,
    "ceil": math.ceil,
}
_CONSTS: dict[str, float] = {"pi": math.pi, "e": math.e}

MAX_EXPR_LEN = 300
MAX_EXPONENT = 100
MAX_MAGNITUDE = 1e100
MAX_NODES = 200


class CalculatorArgs(ToolArgs):
    expression: str = Field(description="Arithmetic expression, e.g. '(1520.5 - 1200) / 1200 * 100'.")


def safe_eval(expression: str) -> Number:
    if len(expression) > MAX_EXPR_LEN:
        raise ToolError(f"Expression longer than {MAX_EXPR_LEN} characters.")
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError as exc:
        raise ToolError(f"Invalid expression: {exc.msg}") from None
    if sum(1 for _ in ast.walk(tree)) > MAX_NODES:
        raise ToolError("Expression too complex.")
    return _check(_eval(tree.body))


def _check(value: Number) -> Number:
    if not isinstance(value, int | float):  # e.g. complex from (-8) ** 0.5
        raise ToolError("Result is not a real number.")
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        raise ToolError("Result is not a finite number.")
    if abs(value) > MAX_MAGNITUDE:
        raise ToolError("Result magnitude too large.")
    return value


def _eval(node: ast.AST) -> Number:
    if isinstance(node, ast.Constant) and isinstance(node.value, int | float) and not isinstance(node.value, bool):
        return _check(node.value)
    if isinstance(node, ast.BinOp) and type(node.op) in _BIN_OPS:
        left, right = _eval(node.left), _eval(node.right)
        if isinstance(node.op, ast.Pow) and abs(right) > MAX_EXPONENT:
            raise ToolError(f"Exponent larger than {MAX_EXPONENT}.")
        try:
            return _check(_BIN_OPS[type(node.op)](left, right))
        except ZeroDivisionError:
            raise ToolError("Division by zero.") from None
        except OverflowError:
            raise ToolError("Result magnitude too large.") from None
    if isinstance(node, ast.UnaryOp) and type(node.op) in _UNARY_OPS:
        return _UNARY_OPS[type(node.op)](_eval(node.operand))
    if isinstance(node, ast.Name) and node.id in _CONSTS:
        return _CONSTS[node.id]
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in _FUNCS
        and not node.keywords
    ):
        args = [_eval(a) for a in node.args]
        try:
            return _check(_FUNCS[node.func.id](*args))
        except (ValueError, TypeError, OverflowError) as exc:
            raise ToolError(f"{node.func.id}: {exc}") from None
    raise ToolError(f"Unsupported syntax: {type(node).__name__}")


class CalculatorTool:
    name: ClassVar[str] = "calculator"
    description: ClassVar[str] = (
        "Evaluate an arithmetic expression exactly. Use this for every calculation instead of "
        "doing math in your head. Supports + - * / // % **, parentheses, constants pi and e, and "
        "functions sqrt, log, log10, exp, abs, round, min, max, floor, ceil."
    )
    args_model: ClassVar[type[ToolArgs]] = CalculatorArgs
    policy: ClassVar[ToolPolicy] = ToolPolicy(timeout_seconds=2.0)

    async def run(self, args: CalculatorArgs, ctx: ToolContext) -> str:
        value = safe_eval(args.expression)
        if isinstance(value, float) and value.is_integer() and abs(value) < 1e15:
            value = int(value)
        return f"{args.expression} = {value}"
