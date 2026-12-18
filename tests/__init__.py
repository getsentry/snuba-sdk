from __future__ import annotations

import types
from typing import Callable, Optional

from snuba_sdk.column import Column
from snuba_sdk.conditions import And, BooleanCondition, Condition, Or
from snuba_sdk.formula import Formula
from snuba_sdk.function import CurriedFunction, Function
from snuba_sdk.timeseries import Timeseries


def unchecked[T](factory: Callable[..., T], *args: object, **kwargs: object) -> T:
    """Call factory without static argument checks, for tests of runtime validation."""
    return factory(*args, **kwargs)


# Wrappers to lazily build the expressions
def cond(lhs: object, op: object, rhs: object = None) -> Callable[[], Condition]:
    def to_cond() -> Condition:
        return unchecked(Condition, lhs, op, rhs)

    return to_cond


def bool_cond(op: object, conditions: object) -> Callable[[], BooleanCondition]:
    def to_bool() -> BooleanCondition:
        return unchecked(BooleanCondition, op, conditions)

    return to_bool


def and_cond(conditions: object) -> Callable[[], And]:
    def to_and() -> And:
        return unchecked(And, conditions)

    return to_and


def or_cond(conditions: object) -> Callable[[], Or]:
    def to_or() -> Or:
        return unchecked(Or, conditions)

    return to_or


def col(name: object) -> Callable[[], Column]:
    def to_column() -> Column:
        return unchecked(Column, name)

    return to_column


def func(
    function: object, parameters: list[object], alias: object = None
) -> Callable[[], Function]:
    def to_func() -> Function:
        params = []
        for param in parameters:
            if isinstance(param, types.FunctionType):
                params.append(param())
            else:
                params.append(param)

        return unchecked(Function, function, params, alias)

    return to_func


def cur_func(
    function: object,
    initializers: Optional[list[object]],
    parameters: list[object],
    alias: object = None,
) -> Callable[[], CurriedFunction]:
    def to_func() -> CurriedFunction:
        initers = None
        if initializers is not None:
            initers = []
            for initer in initializers:
                if isinstance(initer, types.FunctionType):
                    initers.append(initer())
                else:
                    initers.append(initer)

        params = []
        for param in parameters:
            if isinstance(param, types.FunctionType):
                params.append(param())
            else:
                params.append(param)

        return unchecked(CurriedFunction, function, initers, params, alias)

    return to_func


def formula(
    operator: object,
    parameters: object,
    filters: object = None,
    groupby: object = None,
) -> Callable[[], Formula]:
    def to_formula() -> Formula:
        return unchecked(
            Formula,
            function_name=operator,
            parameters=parameters,
            filters=filters,
            groupby=groupby,
        )

    return to_formula


def timeseries(
    metric: object,
    aggregate: object,
    aggregate_params: object = None,
    filters: object = None,
    groupby: object = None,
) -> Callable[[], Timeseries]:
    def to_timeseries() -> Timeseries:
        return unchecked(
            Timeseries, metric, aggregate, aggregate_params, filters, groupby
        )

    return to_timeseries
