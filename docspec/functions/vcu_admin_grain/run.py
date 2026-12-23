"""Calls the project's own classifier, so there is one copy of the rules."""

from docspec_function import scalar_function

from eavs.geo_bridge import classify_vcu_admin_grain


@scalar_function
def vcu_admin_grain(state, jurisdiction, resolution):
    rows = zip(state.to_pylist(), jurisdiction.to_pylist(), resolution.to_pylist(), strict=True)
    return [classify_vcu_admin_grain(*row) for row in rows]
