from datetime import date
from typing import Union

from snuba_sdk.conditions import (
    BooleanCondition,
    BooleanOp,
    Condition,
    ConditionGroup,
    Op,
)
from snuba_sdk.expressions import Expression, ScalarLiteralType


class OrOptimizer:
    def optimize(self, condition_group: ConditionGroup) -> Union[ConditionGroup, None]:
        """
        Given a condition group, returns a new condition group with optimized or-conditions,
        or None if the conditions can't be optimized.

        Specifically, any conditions that have the form:
        BooleanCondition(OR, [tag=val1,tag=val2, tag=val3, ...])
        become
        Condition(tag, IN, [tag=val1,tag=val2, tag=val3, ...])
        """
        optimized = False
        new_filters = []
        for cond in condition_group:
            res = self._optimize_condition(cond)

            if res is not None:
                optimized = True
                new_filters.append(res)
            else:
                new_filters.append(cond)

        if optimized:
            return new_filters
        return None

    def _optimize_condition(
        self, cond: Union[BooleanCondition, Condition]
    ) -> Union[BooleanCondition, Condition, None]:
        """
        Given a condition, returns the optimized version, or None if it can't be optimized
        """
        if not isinstance(cond, BooleanCondition) or cond.op != BooleanOp.OR:
            return None

        if len(cond.conditions) == 0:
            return None

        curr = cond.conditions[0]
        if not isinstance(curr, Condition) or curr.op != Op.EQ:
            # can't be optimized
            return None
        shared_lhs = curr.lhs
        rhsides: list[Expression | ScalarLiteralType] = []
        for curr in cond.conditions:
            if (
                not isinstance(curr, Condition)
                or curr.op != Op.EQ
                or (shared_lhs and curr.lhs != shared_lhs)
            ):
                # can't be optimized
                return None
            rhs = curr.rhs
            if rhs is not None and not isinstance(
                rhs, (Expression, bool, str, bytes, float, int, date)
            ):
                return None
            rhsides.append(rhs)
        return Condition(shared_lhs, Op.IN, rhsides)
