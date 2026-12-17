"""DeepPrep's released tree-based reasoning controller on native operator DAGs."""

import re
from src.agents.base import public_task, PLATFORM_CONTRACT, dumps, execution_feedback, initial_workflow, require_outputs
from src.agents.common.budget import BudgetExceeded
from src.agents.common.checked_native import CheckedNativeAgent


DEEPPREP_PROMPT = """
You are DeepPrep, solving a complex data-preparation task over multiple interactions.
First use <operator> to explore; do not try to complete a complex task in one step.
Reflect on the previous observation in <think>...</think>, followed by exactly one of:
<operator>{"node":[...],"edges":[...]}</operator> for an exploratory workflow, or
<solution>{"node":[...],"edges":[...]}</solution> for the final complete workflow.
Each operator or solution contains the FULL path starting from the original source
readers, not an incremental patch. You may revisit any previously explored prefix and
branch to a different sequence. Observe every returned intermediate state before choosing
the next path. Use only original source readers and states computed from them.
During exploration, split complex tasks into sub-tasks and generate only the part of the
path needed to inspect the next intermediate results. When previous exploration establishes
a correct path, or on the final turn, summarize the explored operators in <solution>.
Check observed tables against the target schema and do not output redundant columns.
Previews are truncated; use multi-step filtering when needed rather than assuming a preview
contains every record. Correct wrong operators in the next path using execution feedback.
Exploration need not have a target writer. A solution must end in agent-configured target
writer(s), the native equivalent of Terminate. It is checked by executing the full graph.
Never output observation tags; the executor supplies observations. The task context specifies
the exploration-turn and operator limits, followed by one final turn. Source readers do
not count toward the exploratory operator limit.
Output exactly one operator OR solution
tag, not both, and close the tag after complete JSON. Configure native readers
in every path. A final solution must include fully configured writers and their edges;
an exploratory path without writers is not a solution. Use observed field names and
values to address concrete errors rather than repeating an unchanged failed path.
"""


# Adapted from the two demonstrations in upstream b4e64b0; see README.
# These static examples are never executed or completed on behalf of a task.
DEMONSTRATIONS = [{'name': 'Official demonstration 1: invoice counts; native task and operator adaptation',
  'input': {'source_tables': [{'table_id': 'table_1',
                               'columns': [{'name': 'invoice_id', 'type': 'BIGINT'},
                                           {'name': 'client_id', 'type': 'BIGINT'},
                                           {'name': 'invoice_status', 'type': 'TEXT'},
                                           {'name': 'invoice_details', 'type': 'TEXT'}],
                               'storage_type': 'mysql',
                               'access': {'storage_type': 'mysql',
                                          'connection': 'DEMO_MYSQL',
                                          'database': 'demo',
                                          'schema': '',
                                          'table': 'demo_invoices'},
                               'row_count': 4,
                               'sample_values': {'invoice_id': [1, 2, 3, 4],
                                                 'client_id': [5, 9, 15, 8],
                                                 'invoice_status': ['Working', 'Starting'],
                                                 'invoice_details': ['excellent', 'good', 'ok']}}],
            'target_schema': [{'table_id': 'target_1',
                               'access': {'storage_type': 'mysql',
                                          'connection': 'DEMO_MYSQL',
                                          'database': 'demo',
                                          'schema': '',
                                          'table': 'demo_invoice_counts'},
                               'columns': [{'name': 'client_id',
                                            'type': 'BIGINT',
                                            'description': 'One row per distinct client.'},
                                           {'name': 'invoice_count',
                                            'type': 'BIGINT',
                                            'description': 'Count invoice entries for that client; '
                                                           'invoice_id is non-null in this example.'}]}]},
  'messages': [{'role': 'assistant',
                'content': '<think>Group by client and count non-null invoice '
                           'IDs.</think><operator>{"node":[{"node_id":"read_invoices","node_name":"read_invoices","operation_id":"tableinput","operation_name":"TableInput","params":{"connection":"DEMO_MYSQL","sql":"SELECT '
                           '`invoice_id`, `client_id`, `invoice_status`, `invoice_details` FROM '
                           '`demo_invoices`","distribute":true,"limit":"0","execute_each_row":false,"variables_active":false,"lookup":null}},{"node_id":"count_invoices","node_name":"count_invoices","operation_id":"memorygroupby","operation_name":"MemoryGroupBy","params":{"group":{"field":[{"name":"client_id"}]},"fields":{"field":[{"aggregate":"invoice_id","subject":"invoice_id","type":"COUNT_ALL"}]},"distribute":true,"give_back_row":false}}],"edges":[{"edge_id":"e0","source_node_id":"read_invoices","target_node_id":"count_invoices"}]}</operator>'},
               {'role': 'user',
                'content': '<observation>{"success":true,"observations":[{"node_id":"count_invoices","schema":[{"name":"client_id","type":"Integer"},{"name":"invoice_id","type":"Integer"}],"rows":[["5","1"],["9","1"],["15","1"],["8","1"]]}]}\n<reminder>You can use operator tag for further exploration (You have 4 more exploration turns left) or use solution tag to output the final operator chain. You can refer to the results in previous turns, but remember to generate operator chain from the scratch.</reminder></observation>'},
               {'role': 'assistant',
                'content': '<think>The count is named invoice_id; explicitly rename it to the required '
                           'invoice_count.</think><operator>{"node":[{"node_id":"read_invoices","node_name":"read_invoices","operation_id":"tableinput","operation_name":"TableInput","params":{"connection":"DEMO_MYSQL","sql":"SELECT '
                           '`invoice_id`, `client_id`, `invoice_status`, `invoice_details` FROM '
                           '`demo_invoices`","distribute":true,"limit":"0","execute_each_row":false,"variables_active":false,"lookup":null}},{"node_id":"count_invoices","node_name":"count_invoices","operation_id":"memorygroupby","operation_name":"MemoryGroupBy","params":{"group":{"field":[{"name":"client_id"}]},"fields":{"field":[{"aggregate":"invoice_id","subject":"invoice_id","type":"COUNT_ALL"}]},"distribute":true,"give_back_row":false}},{"node_id":"rename_count","node_name":"rename_count","operation_id":"selectvalues","operation_name":"SelectValues","params":{"fields":{"select_unspecified":false,"field":[{"name":"client_id","rename":"","length":-1,"precision":-1},{"name":"invoice_id","rename":"invoice_count","length":-1,"precision":-1}]},"distribute":true}}],"edges":[{"edge_id":"e0","source_node_id":"read_invoices","target_node_id":"count_invoices"},{"edge_id":"e1","source_node_id":"count_invoices","target_node_id":"rename_count"}]}</operator>'},
               {'role': 'user',
                'content': '<observation>{"success":true,"observations":[{"node_id":"count_invoices","schema":[{"name":"client_id","type":"Integer"},{"name":"invoice_id","type":"Integer"}],"rows":[["5","1"],["9","1"],["15","1"],["8","1"]]},{"node_id":"rename_count","schema":[{"name":"client_id","type":"Integer"},{"name":"invoice_count","type":"Integer"}],"rows":[["5","1"],["9","1"],["15","1"],["8","1"]]}]}\n<reminder>You can use operator tag for further exploration (You have 3 more exploration turns left) or use solution tag to output the final operator chain. You can refer to the results in previous turns, but remember to generate operator chain from the scratch.</reminder></observation>'},
               {'role': 'assistant',
                'content': '<think>Use the explored grouping and rename, then write the '
                           'target.</think><solution>{"node":[{"node_id":"read_invoices","node_name":"read_invoices","operation_id":"tableinput","operation_name":"TableInput","params":{"connection":"DEMO_MYSQL","sql":"SELECT '
                           '`invoice_id`, `client_id`, `invoice_status`, `invoice_details` FROM '
                           '`demo_invoices`","distribute":true,"limit":"0","execute_each_row":false,"variables_active":false,"lookup":null}},{"node_id":"count_invoices","node_name":"count_invoices","operation_id":"memorygroupby","operation_name":"MemoryGroupBy","params":{"group":{"field":[{"name":"client_id"}]},"fields":{"field":[{"aggregate":"invoice_id","subject":"invoice_id","type":"COUNT_ALL"}]},"distribute":true,"give_back_row":false}},{"node_id":"rename_count","node_name":"rename_count","operation_id":"selectvalues","operation_name":"SelectValues","params":{"fields":{"select_unspecified":false,"field":[{"name":"client_id","rename":"","length":-1,"precision":-1},{"name":"invoice_id","rename":"invoice_count","length":-1,"precision":-1}]},"distribute":true}},{"node_id":"write_counts","node_name":"write_counts","operation_id":"tableoutput","operation_name":"TableOutput","params":{"connection":"DEMO_MYSQL","schema":"","table":"demo_invoice_counts","distribute":true,"commit":"1000","truncate":false,"ignore_errors":false,"specify_fields":false,"partitioning_enabled":false,"partitioning_field":"","partitioning_monthly":true,"partitioning_daily":false,"use_batch":true,"tablename_in_field":false,"tablename_field":"","tablename_in_table":true,"return_keys":false,"return_field":null,"fields":{"field":[]}}}],"edges":[{"edge_id":"e0","source_node_id":"read_invoices","target_node_id":"count_invoices"},{"edge_id":"e1","source_node_id":"count_invoices","target_node_id":"rename_count"},{"edge_id":"e2","source_node_id":"rename_count","target_node_id":"write_counts"}]}</solution>'}]},
 {'name': 'Official demonstration 2: distinct plane count; native task and operator adaptation',
  'input': {'source_tables': [{'table_id': 'table_1',
                               'columns': [{'name': 'pilot_name', 'type': 'TEXT'},
                                           {'name': 'attribute', 'type': 'TEXT'},
                                           {'name': 'b1', 'type': 'TEXT'},
                                           {'name': 'B-52 Bomber', 'type': 'TEXT'},
                                           {'name': 'f14', 'type': 'TEXT'},
                                           {'name': 'F-17 Fighter', 'type': 'TEXT'},
                                           {'name': 'pc', 'type': 'TEXT'}],
                               'storage_type': 'mysql',
                               'access': {'storage_type': 'mysql',
                                          'connection': 'DEMO_MYSQL',
                                          'database': 'demo',
                                          'schema': '',
                                          'table': 'demo_pilots'},
                               'row_count': 5,
                               'sample_values': {'pilot_name': ['Celko',
                                                                'Higgins',
                                                                'Jones',
                                                                'Smith',
                                                                'Wilson'],
                                                 'attribute': ['age'],
                                                 'b1': [None, '41.0', '52.0'],
                                                 'B-52 Bomber': [None, '34.0', '24.0', '26.0'],
                                                 'f14': [None, '50.0', '32.0', '45.0', '24.0'],
                                                 'F-17 Fighter': [None, '35.0'],
                                                 'pc': ['"23.0"', '"30.0"', 'nan']}}],
            'target_schema': [{'table_id': 'target_1',
                               'access': {'storage_type': 'mysql',
                                          'connection': 'DEMO_MYSQL',
                                          'database': 'demo',
                                          'schema': '',
                                          'table': 'demo_plane_count'},
                               'columns': [{'name': 'plane_count',
                                            'type': 'BIGINT',
                                            'description': 'Single row: count distinct plane labels with at '
                                                           'least one non-missing age. Remove surrounding '
                                                           'quotes; null, empty text and case-insensitive '
                                                           'nan are missing.'}]}]},
  'messages': [{'role': 'assistant',
                'content': '<think>Unpivot same-typed age columns, clean quotes and nan, reject missing '
                           'values, cast numbers, deduplicate plane names and '
                           'count.</think><operator>{"node":[{"node_id":"read_pilots","node_name":"read_pilots","operation_id":"tableinput","operation_name":"TableInput","params":{"connection":"DEMO_MYSQL","sql":"SELECT '
                           '`pilot_name`, `attribute`, `b1`, `B-52 Bomber`, `f14`, `F-17 Fighter`, `pc` FROM '
                           '`demo_pilots`","distribute":true,"limit":"0","execute_each_row":false,"variables_active":false,"lookup":null}},{"node_id":"unpivot_planes","node_name":"unpivot_planes","operation_id":"normaliser","operation_name":"Normaliser","params":{"typefield":"plane_name","fields":{"field":[{"name":"b1","value":"b1","norm":"age_value"},{"name":"B-52 '
                           'Bomber","value":"B-52 '
                           'Bomber","norm":"age_value"},{"name":"f14","value":"f14","norm":"age_value"},{"name":"F-17 '
                           'Fighter","value":"F-17 '
                           'Fighter","norm":"age_value"},{"name":"pc","value":"pc","norm":"age_value"}]},"distribute":true}},{"node_id":"clean_age","node_name":"clean_age","operation_id":"replacestring","operation_name":"ReplaceString","params":{"fields":{"field":[{"in_stream_name":"age_value","out_stream_name":"","use_regex":true,"replace_string":"(?i)(^\\"|\\"$|^nan$)","replace_by_string":"","set_empty_string":true,"replace_field_by_string":null,"whole_word":false,"case_sensitive":true,"is_unicode":false}]},"distribute":true}},{"node_id":"present_age","node_name":"present_age","operation_id":"filterrows","operation_name":"FilterRows","params":{"compare":{"condition":{"negated":"N","leftvalue":"age_value","function":"IS '
                           'NOT '
                           'NULL","operator":"-","rightvalue":null,"value":{"name":null,"type":"String","text":"","mask":null,"length":-1,"precision":-1,"isnull":"N"}}},"distribute":true}},{"node_id":"nonempty_age","node_name":"nonempty_age","operation_id":"filterrows","operation_name":"FilterRows","params":{"compare":{"condition":{"negated":"N","leftvalue":"age_value","function":"<>","operator":"-","rightvalue":null,"value":{"name":null,"type":"String","text":"","mask":null,"length":-1,"precision":-1,"isnull":"N"}}},"distribute":true}},{"node_id":"numeric_age","node_name":"numeric_age","operation_id":"selectvalues","operation_name":"SelectValues","params":{"fields":{"select_unspecified":false,"field":[{"name":"pilot_name","rename":"","length":-1,"precision":-1},{"name":"attribute","rename":"","length":-1,"precision":-1},{"name":"plane_name","rename":"","length":-1,"precision":-1},{"name":"age_value","rename":"","length":-1,"precision":-1}],"meta":[{"name":"age_value","rename":"","type":"Number","length":-1,"precision":-1,"date_format_lenient":false,"lenient_string_to_number":false,"storage_type":"normal","conversion_mask":"","date_format_locale":"","date_format_timezone":"","decimal_symbol":".","grouping_symbol":"","currency_symbol":"","encoding":"UTF-8"}]},"distribute":true}},{"node_id":"distinct_planes","node_name":"distinct_planes","operation_id":"uniquerowsbyhashset","operation_name":"UniqueRowsByHashSet","params":{"fields":{"field":[{"name":"plane_name"}]},"distribute":true,"store_values":true,"reject_duplicate_row":false,"error_description":null}},{"node_id":"count_planes","node_name":"count_planes","operation_id":"memorygroupby","operation_name":"MemoryGroupBy","params":{"group":{"field":[]},"fields":{"field":[{"aggregate":"value","subject":"plane_name","type":"COUNT_ANY"}]},"distribute":true,"give_back_row":false}}],"edges":[{"edge_id":"e0","source_node_id":"read_pilots","target_node_id":"unpivot_planes"},{"edge_id":"e1","source_node_id":"unpivot_planes","target_node_id":"clean_age"},{"edge_id":"e2","source_node_id":"clean_age","target_node_id":"present_age"},{"edge_id":"e3","source_node_id":"present_age","target_node_id":"nonempty_age"},{"edge_id":"e4","source_node_id":"nonempty_age","target_node_id":"numeric_age"},{"edge_id":"e5","source_node_id":"numeric_age","target_node_id":"distinct_planes"},{"edge_id":"e6","source_node_id":"distinct_planes","target_node_id":"count_planes"}]}</operator>'},
               {'role': 'user',
                'content': '<observation>{"success":true,"observations":[{"node_id":"unpivot_planes","schema":[{"name":"pilot_name","type":"String"},{"name":"attribute","type":"String"},{"name":"plane_name","type":"String"},{"name":"age_value","type":"String"}],"rows":[["Smith","age","b1","41.0"],["Wilson","age","b1","52.0"],["Higgins","age","B-52 Bomber","34.0"],["Higgins","age","f14","50.0"],["Celko","age","pc","\\"23.0\\""]]},{"node_id":"clean_age","schema":[{"name":"pilot_name","type":"String"},{"name":"attribute","type":"String"},{"name":"plane_name","type":"String"},{"name":"age_value","type":"String"}],"rows":[["Smith","age","b1","41.0"],["Wilson","age","b1","52.0"],["Higgins","age","B-52 Bomber","34.0"],["Higgins","age","f14","50.0"],["Celko","age","pc","23.0"]]},{"node_id":"present_age","schema":[{"name":"pilot_name","type":"String"},{"name":"attribute","type":"String"},{"name":"plane_name","type":"String"},{"name":"age_value","type":"String"}],"rows":[["Smith","age","b1","41.0"],["Wilson","age","b1","52.0"],["Higgins","age","B-52 Bomber","34.0"],["Higgins","age","f14","50.0"],["Celko","age","pc","23.0"]]},{"node_id":"nonempty_age","schema":[{"name":"pilot_name","type":"String"},{"name":"attribute","type":"String"},{"name":"plane_name","type":"String"},{"name":"age_value","type":"String"}],"rows":[["Smith","age","b1","41.0"],["Wilson","age","b1","52.0"],["Higgins","age","B-52 Bomber","34.0"],["Higgins","age","f14","50.0"],["Celko","age","pc","23.0"]]},{"node_id":"numeric_age","schema":[{"name":"pilot_name","type":"String"},{"name":"attribute","type":"String"},{"name":"plane_name","type":"String"},{"name":"age_value","type":"Number"}],"rows":[["Smith","age","b1","41.0"],["Wilson","age","b1","52.0"],["Higgins","age","B-52 Bomber","34.0"],["Higgins","age","f14","50.0"],["Celko","age","pc","23.0"]]},{"node_id":"distinct_planes","schema":[{"name":"pilot_name","type":"String"},{"name":"attribute","type":"String"},{"name":"plane_name","type":"String"},{"name":"age_value","type":"Number"}],"rows":[["Smith","age","b1","41.0"],["Higgins","age","B-52 Bomber","34.0"],["Higgins","age","f14","50.0"],["Wilson","age","F-17 Fighter","35.0"],["Celko","age","pc","23.0"]]},{"node_id":"count_planes","schema":[{"name":"value","type":"Integer"}],"rows":[["5"]]}]}\n<reminder>You can use operator tag for further exploration (You have 4 more exploration turns left) or use solution tag to output the final operator chain. You can refer to the results in previous turns, but remember to generate operator chain from the scratch.</reminder></observation>'},
               {'role': 'assistant',
                'content': '<think>The computed value is the desired statistic. Select it as plane_count and '
                           'write the requested '
                           'target.</think><solution>{"node":[{"node_id":"read_pilots","node_name":"read_pilots","operation_id":"tableinput","operation_name":"TableInput","params":{"connection":"DEMO_MYSQL","sql":"SELECT '
                           '`pilot_name`, `attribute`, `b1`, `B-52 Bomber`, `f14`, `F-17 Fighter`, `pc` FROM '
                           '`demo_pilots`","distribute":true,"limit":"0","execute_each_row":false,"variables_active":false,"lookup":null}},{"node_id":"unpivot_planes","node_name":"unpivot_planes","operation_id":"normaliser","operation_name":"Normaliser","params":{"typefield":"plane_name","fields":{"field":[{"name":"b1","value":"b1","norm":"age_value"},{"name":"B-52 '
                           'Bomber","value":"B-52 '
                           'Bomber","norm":"age_value"},{"name":"f14","value":"f14","norm":"age_value"},{"name":"F-17 '
                           'Fighter","value":"F-17 '
                           'Fighter","norm":"age_value"},{"name":"pc","value":"pc","norm":"age_value"}]},"distribute":true}},{"node_id":"clean_age","node_name":"clean_age","operation_id":"replacestring","operation_name":"ReplaceString","params":{"fields":{"field":[{"in_stream_name":"age_value","out_stream_name":"","use_regex":true,"replace_string":"(?i)(^\\"|\\"$|^nan$)","replace_by_string":"","set_empty_string":true,"replace_field_by_string":null,"whole_word":false,"case_sensitive":true,"is_unicode":false}]},"distribute":true}},{"node_id":"present_age","node_name":"present_age","operation_id":"filterrows","operation_name":"FilterRows","params":{"compare":{"condition":{"negated":"N","leftvalue":"age_value","function":"IS '
                           'NOT '
                           'NULL","operator":"-","rightvalue":null,"value":{"name":null,"type":"String","text":"","mask":null,"length":-1,"precision":-1,"isnull":"N"}}},"distribute":true}},{"node_id":"nonempty_age","node_name":"nonempty_age","operation_id":"filterrows","operation_name":"FilterRows","params":{"compare":{"condition":{"negated":"N","leftvalue":"age_value","function":"<>","operator":"-","rightvalue":null,"value":{"name":null,"type":"String","text":"","mask":null,"length":-1,"precision":-1,"isnull":"N"}}},"distribute":true}},{"node_id":"numeric_age","node_name":"numeric_age","operation_id":"selectvalues","operation_name":"SelectValues","params":{"fields":{"select_unspecified":false,"field":[{"name":"pilot_name","rename":"","length":-1,"precision":-1},{"name":"attribute","rename":"","length":-1,"precision":-1},{"name":"plane_name","rename":"","length":-1,"precision":-1},{"name":"age_value","rename":"","length":-1,"precision":-1}],"meta":[{"name":"age_value","rename":"","type":"Number","length":-1,"precision":-1,"date_format_lenient":false,"lenient_string_to_number":false,"storage_type":"normal","conversion_mask":"","date_format_locale":"","date_format_timezone":"","decimal_symbol":".","grouping_symbol":"","currency_symbol":"","encoding":"UTF-8"}]},"distribute":true}},{"node_id":"distinct_planes","node_name":"distinct_planes","operation_id":"uniquerowsbyhashset","operation_name":"UniqueRowsByHashSet","params":{"fields":{"field":[{"name":"plane_name"}]},"distribute":true,"store_values":true,"reject_duplicate_row":false,"error_description":null}},{"node_id":"count_planes","node_name":"count_planes","operation_id":"memorygroupby","operation_name":"MemoryGroupBy","params":{"group":{"field":[]},"fields":{"field":[{"aggregate":"value","subject":"plane_name","type":"COUNT_ANY"}]},"distribute":true,"give_back_row":false}},{"node_id":"name_statistic","node_name":"name_statistic","operation_id":"selectvalues","operation_name":"SelectValues","params":{"fields":{"select_unspecified":false,"field":[{"name":"value","rename":"plane_count","length":-1,"precision":-1}]},"distribute":true}},{"node_id":"write_plane_count","node_name":"write_plane_count","operation_id":"tableoutput","operation_name":"TableOutput","params":{"connection":"DEMO_MYSQL","schema":"","table":"demo_plane_count","distribute":true,"commit":"1000","truncate":false,"ignore_errors":false,"specify_fields":false,"partitioning_enabled":false,"partitioning_field":"","partitioning_monthly":true,"partitioning_daily":false,"use_batch":true,"tablename_in_field":false,"tablename_field":"","tablename_in_table":true,"return_keys":false,"return_field":null,"fields":{"field":[]}}}],"edges":[{"edge_id":"e0","source_node_id":"read_pilots","target_node_id":"unpivot_planes"},{"edge_id":"e1","source_node_id":"unpivot_planes","target_node_id":"clean_age"},{"edge_id":"e2","source_node_id":"clean_age","target_node_id":"present_age"},{"edge_id":"e3","source_node_id":"present_age","target_node_id":"nonempty_age"},{"edge_id":"e4","source_node_id":"nonempty_age","target_node_id":"numeric_age"},{"edge_id":"e5","source_node_id":"numeric_age","target_node_id":"distinct_planes"},{"edge_id":"e6","source_node_id":"distinct_planes","target_node_id":"count_planes"},{"edge_id":"e7","source_node_id":"count_planes","target_node_id":"name_statistic"},{"edge_id":"e8","source_node_id":"name_statistic","target_node_id":"write_plane_count"}]}</solution>'}]}]


def tagged(text: str, tag: str) -> str | None:
    match = re.search(rf"<{tag}>\s*(.*?)\s*</{tag}>", text, flags=re.DOTALL | re.IGNORECASE)
    return match.group(1) if match else None


def exploration_feedback(observation):
    feedback = {'success': observation['success']}
    error = observation.get('error_summary') or observation.get('error')
    if error:
        feedback['error'] = error[:1000]
    if 'output_summary' in observation:
        feedback['output_summary'] = observation['output_summary']
    if observation.get('failed_nodes'):
        feedback['failed_nodes'] = observation['failed_nodes']
    if observation.get('prefix_observation_errors'):
        feedback['prefix_observation_errors'] = observation['prefix_observation_errors']
    previews = []
    for node in observation.get('observations', []):
        rows = []
        for row in node.get('rows', [])[:5]:
            if len(dumps(rows + [row])) > 1000:
                break
            rows.append(row)
        preview = {'node_id': node['node_id'], 'schema': node['schema'], 'rows': rows}
        if 'evidence' in node:
            preview['evidence'] = node['evidence']
        previews.append(preview)
    if previews:
        feedback['observations'] = previews
    return feedback


class DeepPrepAgent(CheckedNativeAgent):
    name = "deepprep"
    method_version = "repository_b4e64b0_native_prefix_observations"
    upstream_commit = "b4e64b0b7997391bf91c0f614dccfbad03610ecf"

    def __init__(self, client, catalog, observe, *, max_explore_turn: int = 5,
                 max_explore_op: int = 50, agent_max_err_cnt: int = 5, **kwargs):
        super().__init__(client, catalog, observe, **kwargs)
        self.max_explore_turn, self.max_explore_op = max_explore_turn, max_explore_op
        self.agent_max_err_cnt = agent_max_err_cnt

    def build_workflow(self, task):
        """Port reasoning_step/_reasoning_step control and message mutation rules.

        Transport/accounting errors still stop at the common experiment boundary;
        the upstream's unbounded HTTP retry is not used by this benchmark.
        """
        task = public_task(task)
        self.start()
        flow = initial_workflow(task)
        messages = []
        for turn in range(1, self.max_explore_turn + 2):
            last_error = None
            for attempt in range(1, self.agent_max_err_cnt + 1):
                # Upstream rebuilds turn one with the last error and reuses history later.
                if turn == 1:
                    step_messages = [
                        {'role': 'system', 'content': PLATFORM_CONTRACT + DEEPPREP_PROMPT +
                         '\n# Demonstrations\n' + dumps(DEMONSTRATIONS)},
                        {'role': 'user', 'content': self.context(task,
                         exploration_turns=self.max_explore_turn, final_turns=1,
                         max_exploratory_operators=self.max_explore_op, last_error=last_error)}]
                else:
                    step_messages = messages
                item = {'turn': turn, 'attempt': attempt}
                try:
                    raw = self.predict(step_messages)
                    item['raw_response'] = raw
                    think = tagged(raw, 'think')
                    operator, solution = tagged(raw, 'operator'), tagged(raw, 'solution')
                    if operator is None and solution is None:
                        raise ValueError('The operator chain and solution cannot be both None')
                    if operator and solution:
                        if turn >= self.max_explore_turn:
                            operator = None
                        else:
                            solution = None
                    content = ('<think> ' + think + ' </think>\n') if think else ''
                    if solution:
                        # Upstream appends a solution to history only after it executes.
                        candidate, _ = self.parse_workflow(solution, item)
                        candidate, expanded = self.prepare_candidate(candidate, task, item)
                        flow = candidate
                        require_outputs(expanded, task)
                        observation = self.contract_observation(item, final=True) or self.observe(expanded, final=True)
                        item['observation'] = observation
                        if not observation.get('success'):
                            raise ValueError('The solution cannot execute: ' + dumps(execution_feedback(observation)))
                        step_messages.append({'role': 'assistant', 'content': content + '<solution> ' + solution + ' </solution>'})
                        messages = step_messages
                        self.trace.append(item)
                        return self.finish(flow, task, 'completed', completed_turn=turn,
                                           method_version=self.method_version)
                    step_messages.append({'role': 'assistant', 'content': content + '<operator> ' + (operator or '') + ' </operator>'})
                    candidate, _ = self.parse_workflow(operator or '', item)
                    candidate, expanded = self.prepare_candidate(candidate, task, item)
                    flow = candidate
                    input_ids = {n['node_id'] for n in expanded['node'] if n['operation_id'] in
                                 {'tableinput', 'csvinput', 'jsoninput', 'mongodbinput'}}
                    n_ops = sum(n['node_id'] not in input_ids for n in expanded['node'])
                    if n_ops > self.max_explore_op:
                        raise ValueError(f'Exploration exceeds {self.max_explore_op} operators')
                    focus = [n['node_id'] for n in expanded['node'] if n['node_id'] not in input_ids]
                    observation = self.contract_observation(item) or self.observe(expanded, focus_ids=focus, exploration=True)
                    item['observation'] = observation
                    if turn >= self.max_explore_turn:
                        reminder = 'This is the last turn to complete the task. You should try to use the solution tag to output the final operator chain.'
                    elif self.max_explore_turn > 10:
                        reminder = 'You can use operator tag for further exploration or use solution tag to output the final operator chain.'
                    else:
                        reminder = f'You can use operator tag for further exploration (You have {self.max_explore_turn - turn} more exploration turns left) or use solution tag to output the final operator chain.'
                    reminder += ' You can refer to the results in previous turns, but remember to generate operator chain from the scratch.'
                    step_messages.append({'role': 'user', 'content': '<observation> ' + dumps(exploration_feedback(observation)) +
                                          '\n<reminder>' + reminder + '</reminder> </observation>'})
                    messages = step_messages
                    self.trace.append(item)
                    break
                except BudgetExceeded as exc:
                    self.trace.append(item)
                    return self.budget_stop(exc, flow, task, method_version=self.method_version)
                except (ValueError, KeyError, TypeError) as exc:
                    last_error = str(exc)
                    item['error'] = last_error
                    self.trace.append(item)
                    if attempt == self.agent_max_err_cnt:
                        return self.finish(flow, task, 'error_budget_exhausted', completed_turn=turn,
                                           method_version=self.method_version)
        return self.finish(flow, task, 'exploration_budget_exhausted', method_version=self.method_version)
