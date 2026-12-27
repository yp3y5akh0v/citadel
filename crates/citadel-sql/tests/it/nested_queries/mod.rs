//! Subqueries, correlated or not, and common table expressions.

mod conditional_join_subqueries;
mod conditional_subqueries;
mod correlated;
mod correlated_partial_decode;
mod correlated_scan;
mod correlated_scopes;
mod correlated_torture;
mod cte;
mod cte_torture;
mod in_subqueries;
mod selective_correlations;
mod subqueries;
mod subqueries_in_expressions;
mod subquery_torture;
