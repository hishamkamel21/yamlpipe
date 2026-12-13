import logging
import re
from typing import Dict, Any, List, Set, Tuple, Optional
from pyspark.sql import DataFrame
import pyspark.sql.functions as F

from yamlpipe.utility.helper import Helper
from yamlpipe.utility.logger import get_logger


logger = get_logger("[ TransformationManager ]")


def apply_transformations(parsed_config: Dict[str, Any], df: DataFrame) -> DataFrame:
    """
    Direct functional entry point for users to run pipeline transformations.

    :param parsed_config: Dictionary containing pipeline specs and parsed stages.
    :param df: Input PySpark DataFrame.
    :return: Transformed PySpark DataFrame.
    """
    manager = TransformationManager(parsed_config, df)
    return manager.execute()


class TransformationManager:
    """Internal manager handling transformation stages and PySpark expressions."""

    def __init__(self, parsed_config: Dict[str, Any], df: DataFrame):
        if not isinstance(parsed_config, dict):
            raise TypeError(
                f"[TransformationManager Error] Expected 'parsed_config' as dict, got {type(parsed_config).__name__}"
            )
        if not isinstance(df, DataFrame):
            raise TypeError(
                f"[TransformationManager Error] Expected 'df' as PySpark DataFrame, got {type(df).__name__}"
            )

        self.parsed_config = parsed_config
        self.df = df
        self.spark = df.sparkSession

        self.main_alias: str = parsed_config.get("alias") or "c"
        self.has_main_been_aliased: bool = False

        registered_list = parsed_config.get("registered_aliases", [self.main_alias])
        self.registered_aliases: Set[str] = set(registered_list)

        raw_table = parsed_config.get("table", "unknown_table")
        self.table_name: str = re.sub(r"[^a-zA-Z0-9_]", "_", Helper.parse_table_name(raw_table))

    def execute(self) -> DataFrame:
        """Sequential execution engine for transformations."""
        logger.info(f"Applying DataFrame transformations for table '{self.table_name}'...")

        joined_dfs: Dict[str, DataFrame] = {self.main_alias: self.df}
        current_df: DataFrame = self.df
        stages: List[Dict[str, Any]] = self.parsed_config.get("stages", [])

        for stage_idx, stage in enumerate(stages, 1):
            if not isinstance(stage, dict):
                logger.warning(f"Skipping Stage {stage_idx}: expected dict, got {type(stage).__name__}")
                continue

            stage_type: Optional[str] = stage.get("type")
            stage_data: List[Dict[str, Any]] = stage.get("data", [])

            if stage_type == "joins":
                logger.info(f"Executing Stage {stage_idx}: JOINS...")

                if not self.has_main_been_aliased:
                    current_df = current_df.alias(self.main_alias)
                    self.has_main_been_aliased = True

                current_df, joined_dfs = self._apply_joins(current_df, stage_data, joined_dfs)

            elif stage_type == "rules":
                logger.info(f"Executing Stage {stage_idx}: RULES...")
                current_df = self._apply_rules(current_df, stage_data)

            else:
                logger.warning(f"Stage {stage_idx} has unrecognized type '{stage_type}'. Skipping.")

            joined_dfs[self.main_alias] = current_df

        logger.info(f"Successfully applied transformations for '{self.table_name}'.")
        return current_df

    def _split_sql_expressions(self, sql_str: str) -> List[str]:
        """Splits a multi-expression SQL string on commas outside parentheses and CASE...END blocks."""
        expressions: List[str] = []
        buf: List[str] = []
        paren_depth = 0
        case_depth = 0
        quote_char: Optional[str] = None
        i = 0
        n = len(sql_str)

        while i < n:
            ch = sql_str[i]

            if quote_char:
                buf.append(ch)
                if ch == "\\" and i + 1 < n:
                    i += 1
                    buf.append(sql_str[i])
                elif ch == quote_char:
                    if i + 1 < n and sql_str[i + 1] == quote_char:
                        i += 1
                        buf.append(sql_str[i])
                    else:
                        quote_char = None
                i += 1
                continue

            if ch in ("'", '"', "`"):
                quote_char = ch
                buf.append(ch)
                i += 1
                continue

            if ch == "(":
                paren_depth += 1
                buf.append(ch)
                i += 1
                continue

            if ch == ")":
                paren_depth = max(0, paren_depth - 1)
                buf.append(ch)
                i += 1
                continue

            if ch.isalpha() or ch == "_":
                start = i
                while i < n and (sql_str[i].isalnum() or sql_str[i] == "_"):
                    i += 1
                word = sql_str[start:i]
                lower_word = word.lower()

                prev_ch = sql_str[start - 1] if start > 0 else ""
                next_ch = sql_str[i] if i < n else ""
                is_word_boundary = (not prev_ch or not (prev_ch.isalnum() or prev_ch == "_")) and (
                    not next_ch or not (next_ch.isalnum() or next_ch == "_")
                )

                if is_word_boundary:
                    if lower_word == "case":
                        case_depth += 1
                    elif lower_word == "end" and case_depth > 0:
                        case_depth -= 1

                buf.append(word)
                continue

            if ch == "," and paren_depth == 0 and case_depth == 0:
                part = "".join(buf).strip()
                if part:
                    expressions.append(part)
                buf = []
                i += 1
                continue

            buf.append(ch)
            i += 1

        tail = "".join(buf).strip()
        if tail:
            expressions.append(tail)

        return expressions

    def _apply_rules(self, df: DataFrame, rules_meta: List[Dict[str, Any]]) -> DataFrame:
        if not isinstance(rules_meta, list):
            logger.warning(f"Expected rules data to be a list, got {type(rules_meta).__name__}")
            return df

        for rule in rules_meta:
            if not isinstance(rule, dict):
                continue

            if "column" in rule and "expression" in rule:
                raw_col = str(rule["column"]).strip()
                target_col = self._strip_prefix(raw_col)
                expr_str = self._sanitize_expression_quotes(str(rule["expression"]).strip())

                df = df.withColumn(target_col, F.expr(expr_str))

            elif "rename" in rule:
                rename_dict = rule["rename"]
                if isinstance(rename_dict, dict):
                    for old_col, new_col in rename_dict.items():
                        cleaned_old = self._strip_prefix(str(old_col).strip())
                        cleaned_new = str(new_col).strip().replace("`", "").replace('"', '')
                        df = df.withColumnRenamed(cleaned_old, cleaned_new)

            elif "filter" in rule:
                filter_cfg = rule["filter"]
                if isinstance(filter_cfg, str):
                    cond_str = self._sanitize_expression_quotes(filter_cfg.strip())
                    if cond_str:
                        df = df.filter(F.expr(cond_str))
                elif isinstance(filter_cfg, list):
                    for cond in filter_cfg:
                        if cond is not None:
                            cond_str = self._sanitize_expression_quotes(str(cond).strip())
                            if cond_str:
                                df = df.filter(F.expr(cond_str))

            elif "run" in rule:
                run_expr = str(rule["run"]).strip()
                if run_expr:
                    sanitized_run_expr = self._sanitize_expression_quotes(run_expr)
                    expressions = self._split_sql_expressions(sanitized_run_expr)

                    for expr in expressions:
                        match = re.search(r'^(.*?)\s+as\s+([`"]?[a-zA-Z0-9_]+[`"]?)\s*$', expr, re.IGNORECASE | re.DOTALL)
                        if match:
                            expr_body = match.group(1).strip()
                            alias_name = match.group(2).strip().replace("`", "").replace('"', '')
                            df = df.withColumn(alias_name, F.expr(expr_body))
                        else:
                            df = df.selectExpr("*", expr)

            elif "select" in rule:
                select_cfg = rule["select"]

                if isinstance(select_cfg, str):
                    sanitized_expr = self._sanitize_expression_quotes(select_cfg.strip())
                    expr_list = self._split_sql_expressions(sanitized_expr)
                    if expr_list:
                        df = df.selectExpr(*expr_list)

                elif isinstance(select_cfg, list):
                    select_cols = [str(c).strip() for c in select_cfg]
                    df = df.select(*[F.col(f"`{c}`") for c in select_cols])

        return df

    def _apply_joins(
        self,
        main_df: DataFrame,
        joins_config: List[Dict[str, Any]],
        joined_dfs: Dict[str, DataFrame]
    ) -> Tuple[DataFrame, Dict[str, DataFrame]]:
        if not isinstance(joins_config, list):
            logger.warning(f"Expected joins data to be a list, got {type(joins_config).__name__}")
            return main_df, joined_dfs

        for join_item in joins_config:
            if not isinstance(join_item, dict):
                continue

            table = join_item.get("table")
            alias = join_item.get("alias")
            how = join_item.get("how", "inner")
            on_clause = join_item.get("on_clause")
            filter_cond = join_item.get("filter")
            select_cols = join_item.get("select_cols")

            if not table or not alias or not on_clause:
                logger.warning(f"Skipping invalid join config item: {join_item}")
                continue

            logger.info(f"Joining table '{table}' as '{alias}' using {how} join...")
            right_df = self.spark.table(table)

            if select_cols:
                if isinstance(select_cols, list):
                    right_df = right_df.select(*[F.col(f"`{c}`") for c in select_cols])
                elif isinstance(select_cols, str):
                    sanitized_select = self._sanitize_expression_quotes(select_cols.strip())
                    expr_list = self._split_sql_expressions(sanitized_select)
                    if expr_list:
                        right_df = right_df.selectExpr(*expr_list)

            if filter_cond:
                sanitized_filter = self._sanitize_expression_quotes(str(filter_cond).strip())
                right_df = right_df.filter(F.expr(sanitized_filter))

            right_df = right_df.alias(alias)
            joined_dfs[alias] = right_df

            if join_item.get("broadcast", False):
                right_df = F.broadcast(right_df)

            main_df = main_df.join(right_df, on=F.expr(on_clause), how=how)

        return main_df, joined_dfs

    def _strip_prefix(self, col_name: str) -> str:
        if "." in col_name:
            prefix, rest = col_name.split(".", 1)
            if prefix in self.registered_aliases:
                return rest
        return col_name

    def _sanitize_expression_quotes(self, expr_str: str) -> str:
        return re.sub(r'(?<!\\)"([^"\\]*(?:\\.[^"\\]*)*)"', r"'\1'", expr_str)