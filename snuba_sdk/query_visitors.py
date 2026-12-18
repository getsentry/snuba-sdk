from __future__ import annotations

from abc import ABC, abstractmethod
from typing import (
    Generic,
    Mapping,
    Optional,
    Sequence,
    Set,
    TypeVar,
    Union,
    override,
)

# Import the module to avoid circular imports.
from snuba_sdk import query as main
from snuba_sdk.column import Column
from snuba_sdk.conditions import ConditionGroup
from snuba_sdk.entity import Entity
from snuba_sdk.expressions import Expression, Granularity, Limit, Offset, Totals
from snuba_sdk.function import CurriedFunction, Function
from snuba_sdk.orderby import LimitBy, OrderBy
from snuba_sdk.query_validation import validate_match
from snuba_sdk.relationships import Join
from snuba_sdk.snuba import is_aggregation_function
from snuba_sdk.storage import Storage
from snuba_sdk.visitors import ExpressionFinder, Translation, entity_aliases


class InvalidQueryError(Exception):
    pass


QVisited = TypeVar("QVisited")


def is_aggregate(
    function: Union[Function, CurriedFunction],
    aggregate_aliases: Optional[set[str]] = None,
) -> bool:
    if is_aggregation_function(function.function, aggregate_aliases):
        return True

    if function.parameters is not None:
        for param in function.parameters:
            if (
                aggregate_aliases is not None
                and isinstance(param, Column)
                and param.name in aggregate_aliases
            ):
                return True
            elif isinstance(param, (CurriedFunction, Function)) and is_aggregate(
                param, aggregate_aliases
            ):
                return True

    return False


def find_column_in_function(
    column: Column, function: Union[Function, CurriedFunction]
) -> bool:
    if function.parameters is not None:
        for param in function.parameters:
            if param == column:
                return True
            elif isinstance(
                param, (Function, CurriedFunction)
            ) and find_column_in_function(column, param):
                return True

    return False


class QueryVisitor(ABC, Generic[QVisited]):
    def visit(self, query: main.Query) -> QVisited:
        fields = query.get_fields()
        returns = {}
        for field in fields:
            returns[field] = getattr(self, f"_visit_{field}")(getattr(query, field))

        return self._combine(query, returns)

    @abstractmethod
    def _combine(self, query: main.Query, returns: Mapping[str, QVisited]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_match(self, match: Union[Entity, Join, main.Query]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_select(
        self, select: Optional[Sequence[main.SelectableExpression]]
    ) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_groupby(
        self, groupby: Optional[Sequence[main.SelectableExpression]]
    ) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_array_join(self, array_join: Optional[Sequence[Column]]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_where(self, where: Optional[ConditionGroup]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_having(self, having: Optional[ConditionGroup]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_orderby(self, orderby: Optional[Sequence[OrderBy]]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_limitby(self, limitby: Optional[LimitBy]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_limit(self, limit: Optional[Limit]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_offset(self, offset: Optional[Offset]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_granularity(self, granularity: Optional[Granularity]) -> QVisited:
        raise NotImplementedError

    @abstractmethod
    def _visit_totals(self, totals: Optional[Totals]) -> QVisited:
        raise NotImplementedError


class Printer(QueryVisitor[str]):
    def __init__(self, pretty: bool = False, is_inner: bool = False) -> None:
        self.translator = Translation()
        self.pretty = pretty
        self.is_inner = is_inner

    @override
    def visit(self, query: main.Query) -> str:
        if isinstance(query.match, Join):
            with entity_aliases(self.translator):
                return super().visit(query)

        return super().visit(query)

    @override
    def _combine(self, query: main.Query, returns: Mapping[str, str]) -> str:
        clause_order = query.get_fields()
        separator = "\n" if (self.pretty and not self.is_inner) else " "
        formatted = separator.join([returns[c] for c in clause_order if returns[c]])

        if self.pretty and not self.is_inner:
            prefix = ""
            formatted = f"{prefix}{formatted}"

        return formatted

    @override
    def _visit_match(self, match: Union[Entity, Storage, Join, main.Query]) -> str:
        if isinstance(match, (Entity, Storage, Join)):
            return f"MATCH {self.translator.visit(match)}"

        # We need a separate translator that can recurse through the subqueries
        # with different settings.
        translator = Printer(self.pretty, True)
        subquery = translator.visit(match)
        return "MATCH { %s }" % subquery

    @override
    def _visit_select(
        self, select: Optional[Sequence[main.SelectableExpression]]
    ) -> str:
        if select is not None and len(select) > 0:
            return f"SELECT {', '.join(self.translator.visit(s) for s in select)}"
        return ""

    @override
    def _visit_groupby(
        self, groupby: Optional[Sequence[main.SelectableExpression]]
    ) -> str:
        if groupby is not None and len(groupby) > 0:
            return f"BY {', '.join(self.translator.visit(g) for g in groupby)}"
        return ""

    @override
    def _visit_array_join(self, array_join: Optional[Sequence[Column]]) -> str:
        if array_join is not None and len(array_join) > 0:
            return f"ARRAY JOIN {', '.join(self.translator.visit(col) for col in array_join)}"
        return ""

    @override
    def _visit_where(self, where: Optional[ConditionGroup]) -> str:
        if where is not None and len(where) > 0:
            return f"WHERE {' AND '.join(self.translator.visit(w) for w in where)}"
        return ""

    @override
    def _visit_having(self, having: Optional[ConditionGroup]) -> str:
        if having is not None and len(having) > 0:
            return f"HAVING {' AND '.join(self.translator.visit(h) for h in having)}"
        return ""

    @override
    def _visit_orderby(self, orderby: Optional[Sequence[OrderBy]]) -> str:
        if orderby is not None and len(orderby) > 0:
            return f"ORDER BY {', '.join(self.translator.visit(o) for o in orderby)}"
        return ""

    @override
    def _visit_limitby(self, limitby: Optional[LimitBy]) -> str:
        if limitby is not None:
            return f"LIMIT {self.translator.visit(limitby)}"
        return ""

    @override
    def _visit_limit(self, limit: Optional[Limit]) -> str:
        if limit is not None:
            return f"LIMIT {self.translator.visit(limit)}"
        return ""

    @override
    def _visit_offset(self, offset: Optional[Offset]) -> str:
        if offset is not None:
            return f"OFFSET {self.translator.visit(offset)}"
        return ""

    @override
    def _visit_granularity(self, granularity: Optional[Granularity]) -> str:
        if granularity is not None:
            return f"GRANULARITY {self.translator.visit(granularity)}"
        return ""

    @override
    def _visit_totals(self, totals: Optional[Totals]) -> str:
        if totals is not None:
            return f"TOTALS {self.translator.visit(totals)}"
        return ""


class ExpressionSearcher(QueryVisitor[Set[Expression]]):
    def __init__(self, exp_type: type[Expression]) -> None:
        self.expression_finder = ExpressionFinder(exp_type)

    @override
    def _combine(
        self, query: main.Query, returns: Mapping[str, set[Expression]]
    ) -> set[Expression]:
        found = set()
        for ret in returns.values():
            found |= ret
        return found

    @override
    def _visit_match(self, match: Union[Entity, Join, main.Query]) -> set[Expression]:
        if isinstance(match, (Entity, Join)):
            return self.expression_finder.visit(match)
        return set()

    def __aggregate(self, terms: Optional[Sequence[Expression]]) -> set[Expression]:
        found: set[Expression] = set()
        if terms is not None:
            for t in terms:
                found |= self.expression_finder.visit(t)
        return found

    @override
    def _visit_select(
        self, select: Optional[Sequence[main.SelectableExpression]]
    ) -> set[Expression]:
        return self.__aggregate(select)

    @override
    def _visit_groupby(
        self, groupby: Optional[Sequence[main.SelectableExpression]]
    ) -> set[Expression]:
        return self.__aggregate(groupby)

    @override
    def _visit_array_join(
        self, array_join: Optional[Sequence[Column]]
    ) -> set[Expression]:
        return self.__aggregate(array_join)

    @override
    def _visit_where(self, where: Optional[ConditionGroup]) -> set[Expression]:
        return self.__aggregate(where)

    @override
    def _visit_having(self, having: Optional[ConditionGroup]) -> set[Expression]:
        return self.__aggregate(having)

    @override
    def _visit_orderby(self, orderby: Optional[Sequence[OrderBy]]) -> set[Expression]:
        return self.__aggregate(orderby)

    @override
    def _visit_limitby(self, limitby: Optional[LimitBy]) -> set[Expression]:
        return self.expression_finder.visit(limitby) if limitby else set()

    @override
    def _visit_limit(self, limit: Optional[Limit]) -> set[Expression]:
        return self.expression_finder.visit(limit) if limit else set()

    @override
    def _visit_offset(self, offset: Optional[Offset]) -> set[Expression]:
        return self.expression_finder.visit(offset) if offset else set()

    @override
    def _visit_granularity(self, granularity: Optional[Granularity]) -> set[Expression]:
        return self.expression_finder.visit(granularity) if granularity else set()

    @override
    def _visit_totals(self, totals: Optional[Totals]) -> set[Expression]:
        return self.expression_finder.visit(totals) if totals else set()


class Validator(QueryVisitor[None]):
    def __init__(self) -> None:
        super().__init__()
        self.column_finder = ExpressionSearcher(Column)

    @override
    def _combine(self, query: main.Query, returns: Mapping[str, None]) -> None:
        validate_match(query, self.column_finder)

        if query.select is None or len(query.select) == 0:
            raise InvalidQueryError("query must have at least one expression in select")

        if (
            query.totals
            and query.totals.totals
            and (query.groupby is None or len(query.groupby) == 0)
        ):
            raise InvalidQueryError("totals is only valid with a groupby")

    @override
    def _visit_match(self, match: Union[Entity, Storage, Join, main.Query]) -> None:
        match.validate()

    def __list_validate(self, values: Optional[Sequence[Expression]]) -> None:
        if values is not None:
            for v in values:
                v.validate()

    @override
    def _visit_select(
        self, select: Optional[Sequence[main.SelectableExpression]]
    ) -> None:
        self.__list_validate(select)

    @override
    def _visit_groupby(
        self, groupby: Optional[Sequence[main.SelectableExpression]]
    ) -> None:
        self.__list_validate(groupby)

    @override
    def _visit_array_join(self, array_join: Optional[Sequence[Column]]) -> None:
        self.__list_validate(array_join)

    @override
    def _visit_where(self, where: Optional[ConditionGroup]) -> None:
        self.__list_validate(where)

    @override
    def _visit_having(self, having: Optional[ConditionGroup]) -> None:
        self.__list_validate(having)

    @override
    def _visit_orderby(self, orderby: Optional[Sequence[OrderBy]]) -> None:
        self.__list_validate(orderby)

    @override
    def _visit_limitby(self, limitby: Optional[LimitBy]) -> None:
        limitby.validate() if limitby is not None else None

    @override
    def _visit_limit(self, limit: Optional[Limit]) -> None:
        limit.validate() if limit is not None else None

    @override
    def _visit_offset(self, offset: Optional[Offset]) -> None:
        offset.validate() if offset is not None else None

    @override
    def _visit_granularity(self, granularity: Optional[Granularity]) -> None:
        granularity.validate() if granularity is not None else None

    @override
    def _visit_totals(self, totals: Optional[Totals]) -> None:
        totals.validate() if totals is not None else None
