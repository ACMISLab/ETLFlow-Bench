"""Opt-in engineering for the three paper baselines; reflection stays unchanged."""
import json
import re

from src.agents.base import BaseAgent, dumps
from .operators import workflow_contract_errors


def compact_json_text(text):
    """Remove JSON formatting whitespace without rewriting any token or string."""
    try:
        parsed = json.loads(text)
    except (ValueError, TypeError):
        return text
    if not isinstance(parsed, (dict, list)):
        return text
    output, quoted, escaped = [], False, False
    for char in text:
        if quoted:
            output.append(char)
            if escaped:
                escaped = False
            elif char == '\\':
                escaped = True
            elif char == '"':
                quoted = False
        elif char == '"':
            output.append(char)
            quoted = True
        elif char not in ' \r\n\t':
            output.append(char)
    return ''.join(output)


def compact_message(text):
    compact = compact_json_text(text)
    if compact != text:
        return compact
    # DeepPrep keeps every path and observation, including earlier branches.
    return re.sub(r'(<(operator|solution|observation)>)(.*?)(</\2>)',
                  lambda m: m[1] + compact_json_text(m[3]) + m[4], text,
                  flags=re.DOTALL)


SEMANTIC_CHECKLIST = """
Check the data transformation, not just whether the destination columns can be created.
In your short plan, identify the source of each new target field and its expression,
the row-level unit of the result, and any join/group/filter/split that changes that unit.
Use the actual meaning of field names and source values. Do not satisfy a derived field
by copying an unrelated field or inserting a constant merely to match its SQL type.
Check a numerical or string expression against available source examples before emitting it.
Calculator DIVIDE uses operand types: integer operands perform integer division even
when value_type is Number. For a floating-point ratio, explicitly convert operands (or
temporary copies) to native Number with SelectValues.fields.meta before DIVIDE. Merely
declaring a SQL DOUBLE target does not convert the stream. BigNumber arithmetic also
needs adequate input precision/scale; check the actual stream types and numerical output.
Preserve precision, sign, nulls and duplicate rows unless the inferred transformation
requires changing them. Empty strings, the text "null", and SQL NULL are different.
Keep exact string contents, including leading/trailing spaces and case, unless cleaning
is supported by the target meaning or cross-source evidence. Do not trim every string.
Match join keys by meaning and representation, not by column position; account for
one-to-many matches. Unpivot repeats other fields; splitting to rows changes row counts.
Any filter or group must have a reason in the public source/target information. If the
input leaves a choice ambiguous, use the simplest supported interpretation and briefly
state the assumption; do not invent a hidden reference rule or copy source rows into
the result as constants. A successful execution or schema check is not evidence that
the values and row multiplicities are correct.
For a target column whose name is a numeric SQL identifier such as 3, TableOutput
requires SQL quoting. At the final SelectValues boundary, select field "3" and rename
it to "`3`"; this preserves the SQL column name and values. Apply this only at the
writer boundary so intermediate operators still reference their actual stream names.
"""


class CheckedNativeAgent(BaseAgent):
    """Retain controllers while validating syntax at their existing repair points."""

    def start(self):
        super().start()
        self.prompt_serialization = []

    def predict(self, messages):
        wire = [{**message, 'content': compact_message(message['content'])} for message in messages]
        self.prompt_serialization.append({
            'call_candidate': self.budget.calls + 1,
            'original_content_bytes': sum(len(m['content'].encode('utf-8')) for m in messages),
            'serialized_content_bytes': sum(len(m['content'].encode('utf-8')) for m in wire),
            'policy': 'json_whitespace_only_no_history_removed'})
        return super().predict(wire)

    def prepare_candidate(self, flow, task, item):
        candidate, expanded = super().prepare_candidate(flow, task, item)
        errors = workflow_contract_errors(candidate, self.catalog)
        item['parameter_contract_errors'] = errors
        return candidate, expanded

    @staticmethod
    def contract_observation(item, *, final=False):
        errors = item.get('parameter_contract_errors', [])
        if errors:
            return {'success': False, 'schema_match': False, 'schema_checked': bool(final),
                    'error': 'Native parameter contract: ' + dumps(errors)}
        return None

    def finish(self, flow, task, status, **extra):
        return super().finish(flow, task, status,
                              prompt_serialization=self.prompt_serialization, **extra)
