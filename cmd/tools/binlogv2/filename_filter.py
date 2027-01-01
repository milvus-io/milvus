"""Filename substring expressions shared by the MinIO diagnostic tools."""


def matches_contains(expression: str, object_name: str) -> bool:
    """Match comma (OR), ampersand (AND), and parenthesized expressions.

    Preserve the tools' existing ungrouped precedence: split on ``&`` first,
    then on commas within each part. Keywords, including ``true`` and
    ``false``, are case-sensitive substrings, never boolean constants.
    """
    expression = expression.strip()
    separators = {'&': [], ',': []}
    depth = 0
    outer_group_end = None
    for index, char in enumerate(expression):
        if char == '(':
            depth += 1
        elif char == ')':
            depth -= 1
            if depth == 0 and outer_group_end is None:
                outer_group_end = index
        elif depth == 0 and char in separators:
            separators[char].append(index)

    # Split only outside groups, and combine actual booleans. Substituting
    # group results into the text would turn them into filename keywords.
    for operator, combine in (('&', all), (',', any)):
        positions = separators[operator]
        if positions:
            boundaries = [-1] + positions + [len(expression)]
            return combine(
                matches_contains(expression[start + 1:end], object_name)
                for start, end in zip(boundaries, boundaries[1:])
            )

    if expression.startswith('(') and outer_group_end == len(expression) - 1:
        return matches_contains(expression[1:-1], object_name)

    return expression in object_name
