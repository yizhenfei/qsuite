import json
import math
import re
from collections import Counter, OrderedDict, deque
from datetime import date
from itertools import groupby
from math import sqrt

import numpy as np


ANN = 242.0
METRICS = ('ic', 'rank_ic', 'portfolio', 'yearly_breakdown', 'quantiles', 'constraints')
VARIANTS = ('jq_native', 'jq_sw2021_backfill', 'jq_is_st_only')
FALSE, TRUE, MISSING = 0, 1, 2
FIELDS = {name: unit for unit, names in (
    ('adj_price', 'open high low close vwap bench_open bench_close'),
    ('amount', 'amount bench_amount cap circ_cap free_cap margin_balance margin_buy margin_repay '
        'short_balance mf_buy_elg_amount mf_sell_elg_amount mf_buy_lg_amount mf_sell_lg_amount '
        'mf_net_amount mf_main_net_amount fin_total_assets fin_total_liab fin_equity '
        'fin_cur_assets fin_cur_liab fin_money_cap fin_revenue_ttm fin_net_profit_ttm '
        'fin_profit_dedt_ttm fin_ocf_ttm fin_rd_exp_ttm fin_capex_ttm fin_revenue_sq '
        'fin_net_profit_sq fin_ocf_sq evt_forecast_net_profit evt_express_revenue '
        'evt_express_net_profit evt_repurchase_amount_90d'),
    ('raw_price', 'raw_close pre_close limit_up limit_down'),
    ('bool', 'has_price_limit is_st evt_forecast_is_loss is_soe is_central_soe is_local_soe is_private'),
    ('number', 'list_days turnover_rate turnover_rate_f pe pe_ttm pb ps ps_ttm dv_ratio dv_ttm '
        'fin_revenue_yoy fin_net_profit_yoy fin_roe fin_roe_dt fin_roa fin_gross_margin '
        'evt_forecast_pchg evt_express_roe evt_float_ratio_30d evt_float_ratio_90d '
        'evt_holder_net_ratio_60d evt_pledge_ratio evt_holder_num evt_holder_num_chg own_change_days'),
    ('volume', 'volume short_volume short_sell_volume short_repay_volume mf_net_vol mf_main_net_vol '
        'etf_share'),
) for name in names.split()}
IDENT = r'[A-Za-z_][A-Za-z_0-9]*'
NUMBER = r'[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?'
TOKEN = re.compile(r'\s*(%s|%s|>=|<=|&&|\|\||[()+*/!,<>-])' % (NUMBER, IDENT), re.ASCII)
PRECEDENCE = {op: level for level, ops in enumerate(
    ('||', '&&', '> >= < <=', '+ -', '* /'), 1) for op in ops.split()}
COMPARISONS = {'>': np.greater, '>=': np.greater_equal, '<': np.less, '<=': np.less_equal}
ROLLING = set(('ts_delay ts_delta ts_ret ts_mean ts_std ts_max ts_min ts_decay_linear ts_rank ts_corr '
               'ts_argmax ts_argmin ts_product ts_wma ts_sumac_max ts_sumac_min').split())
INDUSTRY = {'cs_ind_neutralize_' + level: level for level in ('sector', 'industry', 'subindustry')}
CROSS = {'cs_rank', 'cs_zscore', 'cs_scale'} | set(INDUSTRY)
ALIASES = {'add': '+', 'sub': '-', 'mul': '*', 'safe_div': '/', 'gt': '>', 'ge': '>=',
           'lt': '<', 'le': '<=', 'and': '&&', 'or': '||', 'not': '!'}
FUNCTIONS = {name: 2 for name in ROLLING | set(ALIASES) | {'max', 'min', 'power', 'fill_nan'}}
FUNCTIONS.update({name: 1 for name in CROSS | {'abs', 'sign', 'log1p', 'sqrt', 'neg', 'not', 'to_raw_number'}})
FUNCTIONS.update(ts_corr=3, ts_sma=3, ts_regbeta_if=4, clip=3, where=3)


def numeric_literal(raw, toml=False):
    value = raw.replace('_', '') if toml else raw
    if toml and re.fullmatch(r'0(?:x[0-9a-fA-F]+|o[0-7]+|b[01]+)', value):
        result = int(value, 0)
    elif re.fullmatch(r'[+-]?[0-9]+', value):
        result = int(value)
    elif re.fullmatch(r'[+-]?(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?', value):
        result = float(value)
    else:
        raise ValueError('Invalid numeric literal ' + raw)
    if (isinstance(result, int) and not -2**63 <= result < 2**63) or not math.isfinite(result):
        raise ValueError('Numeric literal out of range ' + raw)
    return result


def parse_toml(source):
    try:
        from toml import loads
    except ImportError:
        root = OrderedDict()
        section = None
        string = r'(?:"(?:[^"\\]|\\.)*"|\'[^\']*\')'
        multiline = '"""' + r'(?:\\.|(?!""").)*' + '"""' + "|'''(?:(?!''').)*'''"
        value_pattern = re.compile(
            r'\s*(?:\# [^\n]*|\[ (params|steps) \] [ \t]* (?:\#[^\n]*)? (?=\n|$)|'
            r'(' + IDENT + '|' + string + r') [ \t]* = [ \t]* (' + multiline + '|'
            + string + r'|[^#\s]+) [ \t]* (?:\#[^\n]*)? (?=\n|$))',
            re.VERBOSE | re.DOTALL)
        rest = source.strip()
        while rest:
            match = value_pattern.match(rest)
            if not match:
                raise ValueError('Invalid factor TOML near ' + repr(rest.splitlines()[0]))
            table, key, raw = match.groups()
            if table:
                if table in root:
                    raise ValueError('Duplicate table ' + table)
                section = root.setdefault(table, OrderedDict())
            elif key:
                key = json.loads(key) if key.startswith('"') else key.strip("'")
                if section is None or key in section:
                    raise ValueError('Unexpected or duplicate key ' + key)
                if raw.startswith('"""'):
                    raw = re.sub(r'\\[ \t]*\r?\n\s*', '', raw[3:-3].lstrip('\n'))
                    value = json.loads('"' + raw.replace('\n', '\\n') + '"')
                elif raw.startswith("'''"):
                    value = raw[3:-3].lstrip('\n')
                elif raw.startswith(('"', "'")):
                    value = json.loads(raw) if raw.startswith('"') else raw[1:-1]
                else:
                    value = numeric_literal(raw, toml=True)
                section[key] = value
            rest = rest[match.end():].lstrip()
    else:
        root = loads(source, _dict=OrderedDict)
    params, steps = root.get('params', {}), root.get('steps', {})
    if set(root) - {'params', 'steps'} or not isinstance(params, dict) or not isinstance(steps, dict):
        raise ValueError('Expected [params] and [steps] tables')
    if not steps or next(reversed(OrderedDict(steps))) != 'output':
        raise ValueError('Expected final output step')
    seen = set(FIELDS)
    for table, types in ((params, (int, float)), (steps, (str,))):
        for name, value in table.items():
            if not re.fullmatch(IDENT, name) or name in seen or type(value) not in types:
                raise ValueError('Invalid or duplicate factor entry ' + name)
            if table is params and (not math.isfinite(value) or (type(value) is int and not -2**63 <= value < 2**63)):
                raise ValueError('Parameter out of range ' + name)
            seen.add(name)
    return params, steps


class ExpressionParser:
    def __init__(self, source):
        self.tokens = []
        source = source.strip()
        offset = 0
        while offset < len(source):
            match = TOKEN.match(source, offset)
            if not match:
                raise ValueError('Invalid expression at offset {}'.format(offset))
            self.tokens.append((match.group(1), match.start(1)))
            offset = match.end()
        self.tokens.append(('', len(source)))
        self.pos = 0

    def peek(self):
        return self.tokens[self.pos][0]

    def take(self, expected=None):
        token, offset = self.tokens[self.pos]
        if not token or (expected is not None and token != expected):
            raise ValueError('Expected {} at offset {}'.format(expected or 'expression', offset))
        self.pos += 1
        return token, offset

    def parse(self, precedence=0):
        token, offset = self.take()
        if token == '(':
            node = self.parse()
            self.take(')')
        elif token in ('+', '-', '!'):
            adjacent = self.tokens[self.pos][1] == offset + 1 and self.peek() != '('
            child = self.parse(6)
            if child[0] == 'constant' and token == '+':
                node = child
            elif child[0] == 'constant' and token == '-' and adjacent:
                node = ('constant', -child[1])
            else:
                node = ({'+': 'pos', '-': 'neg', '!': '!'}[token], child)
        elif token[0].isdigit():
            node = ('constant', numeric_literal(token))
        elif self.peek() == '(':
            self.take('(')
            if token not in FUNCTIONS:
                raise ValueError('Unknown function ' + token)
            args = [self.parse()]
            while self.peek() == ',':
                self.take(',')
                args.append(self.parse())
            self.take(')')
            if len(args) != FUNCTIONS[token]:
                raise ValueError('Wrong argument count for ' + token)
            node = (ALIASES.get(token, token),) + tuple(args)
        elif token in ('NaN', 'nan', 'Inf', 'inf'):
            raise ValueError('Forbidden non-finite literal ' + token)
        elif re.fullmatch(IDENT, token):
            node = ('name', token)
        else:
            raise ValueError('Expected expression at offset {}'.format(offset))
        while self.peek() in PRECEDENCE and PRECEDENCE[self.peek()] >= precedence:
            op, _ = self.take()
            node = (op, node, self.parse(PRECEDENCE[op] + 1))
        return node


def sma_warmup(n, m):
    return 0 if m == n else min((5 * n + m - 1) // m, 252)


def compile_nodes(steps, params):
    nodes = []

    def add(op, arg, shape, unit, warmup=0):
        nodes.append((op, arg, shape, unit, warmup))
        return len(nodes) - 1

    names = {k: add('constant', v, 0, 'number') for k, v in params.items()}

    def compile_expr(expr):
        op, arg = expr[:2]
        if op == 'constant':
            return add(op, arg, 0, 'number')
        if op == 'name':
            if arg in FIELDS:
                return add('field', arg, 1 if arg.startswith('bench_') else 2, FIELDS[arg])
            if arg not in names:
                raise ValueError('Unknown or forward identifier ' + arg)
            return names[arg]
        ids = tuple(compile_expr(child) for child in expr[1:])
        inputs = [nodes[i] for i in ids]
        shape = max(n[2] for n in inputs)
        warmup = max(n[4] for n in inputs)
        units = [n[3] for n in inputs]
        first = units[0]
        numeric = 'bool' not in units

        def aligned(i, j):
            for a, b in ((i, j), (j, i)):
                node = expr[b + 1]
                if node[0] in ('pos', 'neg'):
                    node = node[1]
                if units[a] != 'bool' and units[b] != 'bool' and (
                        units[a] == units[b] or node == ('constant', 0)):
                    return units[a]
            return None

        def integer(node, lower=1, upper=252):
            value = node[1] if node[0] == 'constant' else params.get(node[1]) if node[0] == 'name' else None
            if type(value) is not int or not lower <= value <= upper:
                raise ValueError('{} requires an integer literal or parameter in {}..{}'.format(op, lower, upper))
            return value

        unit = None
        if op == 'ts_sma' and inputs[0][2] and first != 'bool':
            n = integer(expr[2])
            m = integer(expr[3], upper=n)
            warmup += sma_warmup(n, m)
            unit = first
        elif op == 'ts_regbeta_if':
            if first != 'bool' and first == units[1] and units[2] == 'bool' and all(n[2] for n in inputs[:3]):
                warmup += integer(expr[4], lower=2)
                unit = 'number'
        elif op in ROLLING:
            if numeric and all(n[2] for n in inputs[:-1]) and (op != 'ts_product' or first == 'number'):
                warmup += integer(expr[-1])
                unit = 'number' if op in ('ts_ret', 'ts_rank', 'ts_corr', 'ts_argmax', 'ts_argmin') else first
        elif op in CROSS and shape == 2 and numeric:
            unit = 'number'
        elif op == 'to_raw_number' and shape and numeric:
            unit = 'number'
        elif op == 'fill_nan' and inputs[0][2]:
            unit = aligned(0, 1)
        elif op in ('pos', 'neg', 'abs', '+', '-', 'min', 'max', 'clip') and numeric and len(set(units)) == 1:
            unit = first
            if op == 'clip' and inputs[1][0] == inputs[2][0] == 'constant' and inputs[1][1] > inputs[2][1]:
                raise ValueError('Clip lower bound exceeds upper bound')
        elif op == '*' and numeric and 'number' in units:
            unit = units[1] if first == 'number' else first
        elif op == '/' and numeric:
            unit = 'number' if first == units[1] else first if units[1] == 'number' else None
        elif op in ('sign', 'log1p', 'sqrt', 'power') and set(units) == {'number'}:
            unit = 'number'
        elif op in COMPARISONS and aligned(0, 1):
            unit = 'bool'
        elif op in ('&&', '||', '!') and set(units) == {'bool'}:
            unit = 'bool'
        elif op == 'where' and first == 'bool':
            unit = aligned(1, 2)
        if unit is None:
            raise ValueError('Incompatible arguments to {}: {}'.format(op, units))
        if op == 'pos':
            return ids[0]
        if op == 'neg' and inputs[0][0] == 'constant' and inputs[0][1] != -2**63:
            return add('constant', -inputs[0][1], 0, 'number')
        return add(op, ids, shape, unit, warmup)

    for name, expr in steps.items():
        try:
            names[name] = compile_expr(expr)
        except ValueError as error:
            raise ValueError('{}: {}'.format(name, error)) from error
    output = names['output']
    if nodes[output][2] != 2 or nodes[output][3] == 'bool':
        raise ValueError('Expected final numeric Panel output')
    return nodes, output


class Factor:
    def __init__(self, source, overrides=()):
        params, steps = parse_toml(source)
        parsed = OrderedDict()
        for name, expr in steps.items():
            parser = ExpressionParser(expr)
            try:
                parsed[name] = parser.parse()
                if parser.peek():
                    raise ValueError('Unexpected token ' + parser.peek())
            except ValueError as error:
                raise ValueError('{}: {}'.format(name, error)) from error
        nodes, self.output = compile_nodes(parsed, params)
        if overrides:
            for override in overrides:
                key, sep, value = override.partition('=')
                if not sep or key not in params:
                    raise ValueError('Unknown or invalid parameter override ' + override)
                result = numeric_literal(value)
                if type(result) is not type(params[key]):
                    raise ValueError('Parameter {} expects {}'.format(key, type(params[key]).__name__))
                params[key] = result
            nodes, self.output = compile_nodes(parsed, params)
        self.nodes = nodes
        self.warmup_days = nodes[self.output][4]
        self.uses = Counter({self.output: 1})
        for i in range(self.output, -1, -1):
            op, args = nodes[i][:2]
            if self.uses[i] and op not in ('field', 'constant'):
                self.uses.update(args)
        self.fields = {n[1] for i, n in enumerate(nodes) if self.uses[i] and n[0] == 'field'}
        self.group_levels = {INDUSTRY[n[0]] for i, n in enumerate(nodes) if self.uses[i] and n[0] in INDUSTRY}
        if 'etf_share' in self.fields and (self.group_levels or any(
                name in ('is_st', 'cap', 'circ_cap', 'free_cap', 'turnover_rate_f', 'pe', 'pe_ttm',
                         'pb', 'ps', 'ps_ttm', 'dv_ratio', 'dv_ttm')
                or name.startswith(('margin_', 'short_', 'mf_', 'fin_', 'evt_')) for name in self.fields)):
            raise ValueError('Cannot mix stock-only and ETF-only inputs')

    def evaluate(self, fields, mask, factor=None, groups=None, start=None, calendar_offset=0):
        mask = np.asarray(mask, dtype=bool)
        groups = groups or {}
        if self.group_levels - set(groups):
            raise ValueError('Missing industry groups: ' + ', '.join(sorted(self.group_levels - set(groups))))

        def rescale(value, index):
            shape, unit = self.nodes[index][2:4]
            if factor is not None and shape == 2:
                if unit == 'adj_price':
                    return value / factor
                if unit == 'volume':
                    return value * factor
            return value

        first = [len(mask)] * len(self.nodes)
        first[self.output] = 0 if start is None else min(start, len(mask))
        for i in range(self.output, -1, -1):
            op, ids = self.nodes[i][:2]
            if not self.uses[i] or op in ('field', 'constant'):
                continue
            history = 0
            if op == 'ts_sma':
                history = sma_warmup(self.nodes[ids[1]][1], self.nodes[ids[2]][1])
            elif op in ROLLING or op == 'ts_regbeta_if':
                history = self.nodes[ids[-1]][1]
            begin = max(first[i] - history, 0)
            for child in ids:
                first[child] = min(first[child], begin)

        values = {}
        uses = self.uses.copy()
        with np.errstate(invalid='ignore', divide='ignore', over='ignore'):
            for i, (op, arg, shape, unit, _) in enumerate(self.nodes):
                if not uses[i]:
                    continue
                if op == 'field':
                    value = np.asarray(fields[arg], dtype=np.uint8 if unit == 'bool' else float)
                    if arg.startswith('bench_'):
                        value = value.reshape(-1, 1)
                elif op == 'constant':
                    value = float(arg)
                else:
                    args = [values[j] for j in arg]
                    if op in CROSS or op == 'to_raw_number':
                        args[0] = rescale(args[0], arg[0])
                    value = evaluate_op(op, args, mask if shape == 2 else None,
                                        groups.get(INDUSTRY.get(op)), first[i], calendar_offset)
                    for j in arg:
                        uses[j] -= 1
                        if not uses[j]:
                            del values[j]
                values[i] = value
            return rescale(values[self.output], self.output)


def _flat_values(a):
    # Iterate native doubles without boxing each element as a NumPy scalar.
    # Strided and broadcast views stay lazy instead of being copied.
    if a.size and a.dtype == np.float64 and a.flags.c_contiguous:
        return memoryview(a).cast('B').cast('d')
    return a.flat


def _signed_power(x, y):
    if math.isnan(x) or math.isnan(y):
        return math.nan
    if x == 0:
        return 0.0 if y > 0 else math.nan
    try:
        result = math.pow(abs(x), y)
    except OverflowError:
        result = math.inf
    return math.copysign(result, x)


def evaluate_op(op, args, mask, group=None, first=0, calendar_offset=0):
    op = ALIASES.get(op, op)
    x = args[0]
    y = args[1] if len(args) > 1 else None
    operations = {'+': np.add, '-': np.subtract, '*': np.multiply, 'pos': np.positive,
                  'neg': np.negative, 'abs': np.abs, 'min': np.minimum, 'max': np.maximum,
                  'sign': np.sign, 'sqrt': np.sqrt}
    if op in operations:
        return operations[op](*args)
    if op == '/':
        a, b = np.broadcast_arrays(x, y)
        return np.divide(a, b, out=np.full(a.shape, np.nan), where=np.abs(b) > 1e-12)
    if op == 'clip':
        lo, hi = args[1:]
        return np.where(lo <= hi, np.minimum(np.maximum(x, lo), hi), np.nan)
    # Match the scalar ln_1p/powf path. Stream directly into float64 storage
    # so broadcasting does not allocate a full panel of Python objects.
    if op == 'log1p':
        a = np.asarray(x)
        values = (math.log1p(v) if v > -1 else math.nan for v in _flat_values(a))
        return np.fromiter(values, dtype=float, count=a.size).reshape(a.shape)
    if op == 'power':
        a, b = np.broadcast_arrays(x, y)
        values = map(_signed_power, _flat_values(a), _flat_values(b))
        return np.fromiter(values, dtype=float, count=a.size).reshape(a.shape)
    if op in COMPARISONS:
        return np.where(np.isnan(x) | np.isnan(y), MISSING, COMPARISONS[op](x, y)).astype(np.uint8)
    if op in ('&&', '||', '!'):
        if op == '!':
            return np.where(x == MISSING, MISSING, x == FALSE).astype(np.uint8)
        result = (x == TRUE) & (y == TRUE) if op == '&&' else (x == TRUE) | (y == TRUE)
        return np.where((x == MISSING) | (y == MISSING), MISSING, result).astype(np.uint8)
    if op == 'where':
        return np.where(x == MISSING, np.nan, np.where(x == TRUE, y, args[2]))
    if op == 'to_raw_number':
        return x
    if op == 'fill_nan':
        missing = np.isnan(x)
        return np.where(missing if mask is None else missing & mask, y, x)
    if op in CROSS:
        return cross(x, mask, op, group)
    if op == 'ts_sma':
        state = np.full(x.shape[1:], np.nan)
        out = np.empty(x.shape)
        alpha = args[2] / y
        init_row = max(0, first - sma_warmup(int(y), int(args[2])))
        out[:init_row] = np.nan
        for i, row in enumerate(x[init_row:], init_row):
            finite = np.isfinite(row)
            update = np.where((alpha == 1) | ~np.isfinite(state), row, state + alpha * (row - state))
            state = np.where(finite, update, state)
            out[i] = np.where(finite, state, np.nan)
        return out
    if op == 'ts_regbeta_if':
        return regression(x, y, args[2], int(args[3]))
    return rolling(x, int(args[-1]), op, y if op == 'ts_corr' else None, calendar_offset)


def ordered_sum(values, initial=0.0):
    if not len(values):
        return initial
    if initial != 0.0:
        values = np.concatenate(([initial], values))
    return float(np.add.accumulate(values)[-1])


def regression(response, predictor, condition, days):
    y, x, cond = np.broadcast_arrays(response, predictor, condition)
    out = np.full(y.shape, np.nan)
    present = (cond == TRUE) & np.isfinite(x) & np.isfinite(y)
    for t in range(days - 1, len(y)):
        window = slice(t + 1 - days, t + 1)
        valid = present[window]
        count = valid.sum(axis=0)
        first = valid.argmax(axis=0)

        def centered(values):
            data = values[window]
            delta = np.where(valid, data - data[first, np.arange(data.shape[1])], 0.)
            return np.where(valid, delta - np.add.accumulate(delta, axis=0)[-1] / np.maximum(count, 1), 0.)

        dx, dy = centered(x), centered(y)
        xx = np.add.accumulate(dx * dx, axis=0)[-1]
        xy = np.add.accumulate(dx * dy, axis=0)[-1]
        beta = xy / xx
        keep = np.isfinite(y[t]) & (count >= 2) & (xx > 1e-24) & np.isfinite(beta)
        out[t] = np.where(keep, beta, np.nan)
    return out


def geometric_weight(lag):
    weight, base = 1., .9
    while lag:
        if lag & 1:
            weight *= base
        base *= base
        lag //= 2
    return weight


def block_rolling(x, days, op, y, out, calendar_offset=0):
    required = max((3 * days + 4) // 5, 2 if op in ('ts_std', 'ts_corr') else 1)
    best = np.maximum if op == 'ts_sumac_max' else np.minimum

    def extend(state, a, b, pos, back):
        count = state[0]
        valid = np.isfinite(a)
        if b is not None:
            valid &= np.isfinite(b)
        n = count + valid
        value = np.where(valid, a, 0.)
        if op == 'ts_mean':
            _, base, total = state
            base = np.where(valid & (count == 0), a, base)
            return n, base, total + np.where(valid, a - base, 0.)
        if op == 'ts_std':
            _, mean, m2 = state
            delta = np.where(valid, a - mean, 0.)
            mean = mean + delta / np.maximum(n, 1)
            return n, mean, m2 + delta * np.where(valid, a - mean, 0.)
        if op == 'ts_corr':
            _, mx, my, xx, yy, xy = state
            inv = 1. / np.maximum(n, 1)
            dx, dy = np.where(valid, a - mx, 0.), np.where(valid, b - my, 0.)
            mx, my = mx + dx * inv, my + dy * inv
            u, v = np.where(valid, a - mx, 0.), np.where(valid, b - my, 0.)
            return n, mx, my, xx + dx * u, yy + dy * v, xy + dx * v
        if op == 'ts_decay_linear':
            _, total, weighted, weights = state
            total = total + value
            if back:
                return n, total, weighted + total, weights + n
            return n, total, weighted + pos * value, weights + pos * valid
        if op == 'ts_wma':
            _, num, den = state
            if back:
                weight = geometric_weight(pos - 1)
                return n, num + weight * value, den + weight * valid
            return n, num * .9 + value, den * .9 + valid
        if op == 'ts_product':
            return n, state[1] * np.where(valid, a, 1.)
        _, total, extreme = state
        total = total + value
        updated = best(a, a + extreme) if back else best(extreme, total)
        return n, total, np.where(valid, np.where(count == 0, a, updated), extreme)

    def combine(left, right, width):
        lcount, rcount = left[0], right[0]
        n = lcount + rcount
        if op == 'ts_mean':
            a = left[1] + left[2] / np.maximum(lcount, 1)
            b = right[1] + right[2] / np.maximum(rcount, 1)
            return np.where(lcount == 0, b, a + (b - a) * (rcount / np.maximum(n, 1)))
        if op in ('ts_std', 'ts_corr'):
            scale = lcount * rcount / np.maximum(n, 1)
            dx = right[1] - left[1]
            df = np.maximum(n - 1, 1)
            if op == 'ts_std':
                m2 = left[2] + right[2] + dx * dx * scale
                return np.sqrt(np.fmax(np.where(lcount == 0, right[2], m2), 0.) / df)
            dy = right[2] - left[2]
            xx = np.where(lcount == 0, right[3], left[3] + right[3] + dx * dx * scale)
            yy = np.where(lcount == 0, right[4], left[4] + right[4] + dy * dy * scale)
            xy = np.where(lcount == 0, right[5], left[5] + right[5] + dx * dy * scale)
            valid = (xx / df > 1e-24) & (yy / df > 1e-24)
            corr = np.full(xx.shape, np.nan)
            corr[valid] = np.clip(xy[valid] / np.sqrt(xx[valid]) / np.sqrt(yy[valid]), -1., 1.)
            return corr
        if op == 'ts_decay_linear':
            return (left[2] + right[2] + width * right[1]) / (left[3] + right[3] + width * rcount)
        if op == 'ts_wma':
            shift = geometric_weight(days - width)
            return (right[1] + shift * left[1]) / (right[2] + shift * left[2])
        if op == 'ts_product':
            return left[1] * right[1]
        return np.where(lcount == 0, right[2], best(left[2], left[1] + right[2]))

    offset = calendar_offset % days
    total_len = offset + len(x)
    blocks = (total_len + days - 1) // days
    strip = max(1, 500000 // (blocks * days))
    for col in range(0, x.shape[1], strip):
        cols = slice(col, col + strip)
        shape = (blocks, days, x[:, cols].shape[1])

        def padded(data):
            buf = np.full(shape, np.nan)
            buf.reshape(-1, shape[2])[offset:total_len] = data[:, cols]
            return buf

        a = padded(x)
        b = padded(y) if y is not None else None
        zero = np.zeros((blocks, shape[2]))
        size = {'ts_corr': 6, 'ts_decay_linear': 4, 'ts_product': 2}.get(op, 3)
        empty = (zero, np.ones_like(zero)) if op == 'ts_product' else (zero,) * size
        suffix = [empty] * days
        state = empty
        for i in range(days - 1, 0, -1):
            state = extend(state, a[:, i], None if b is None else b[:, i], days - i, True)
            suffix[i - 1] = state
        right = empty
        for i in range(days):
            right = extend(right, a[:, i], None if b is None else b[:, i], i + 1, False)
            skip = int(i < days - 1)
            left = tuple(v[:blocks - skip] for v in suffix[i])
            current = tuple(v[skip:] for v in right)
            result = combine(left, current, days - i - 1)
            valid = (left[0] + current[0] >= required) & np.isfinite(a[skip:, i])
            if b is not None:
                valid &= np.isfinite(b[skip:, i])
            start = i + skip * days - offset
            dest = out[start::days, cols]
            if start < days - 1 and len(valid):
                valid[0] = False
            if op == 'ts_product':
                for row, j in zip(*np.nonzero(valid & ~np.isfinite(result))):
                    t = row * days + start
                    window = x[t + 1 - days:t + 1, col + j]
                    retry = np.multiply.accumulate(window[np.isfinite(window)])[-1]
                    result[row, j] = retry if np.isfinite(retry) else np.nan
            dest[:] = np.where(valid, result, np.nan)[:len(dest)]
    return out


def rolling(x, days, op, y=None, calendar_offset=0):
    if op == 'ts_corr':
        x, y = np.broadcast_arrays(x, y)
    out = np.full(x.shape, np.nan)
    if op in ('ts_delay', 'ts_delta', 'ts_ret'):
        if days < len(x):
            today, past = x[days:], x[:-days]
            if op == 'ts_ret':
                np.divide(today, past, out=out[days:], where=past > 0)
                out[days:] -= 1
            else:
                out[days:] = np.where(np.isnan(today), np.nan, past if op == 'ts_delay' else today - past)
        return out
    if len(x) < days:
        return out
    if op not in ('ts_rank', 'ts_max', 'ts_min', 'ts_argmax', 'ts_argmin'):
        with np.errstate(invalid='ignore', divide='ignore', over='ignore'):
            return block_rolling(x, days, op, y, out, calendar_offset)
    for start in range(days - 1, len(x), 64):
        stop = min(start + 64, len(x))
        today = x[start:stop]
        count = np.zeros(today.shape, dtype=np.int16)
        less, equal = np.zeros_like(count), np.zeros_like(count)
        maximum = op in ('ts_argmax', 'ts_max')
        best = np.full(today.shape, -np.inf if maximum else np.inf)
        position = np.zeros_like(count)
        for offset in range(days):
            left = start - days + 1 + offset
            a = x[left:left + len(today)]
            valid = np.isfinite(a)
            count += valid
            if op == 'ts_rank':
                less += valid & (a < today)
                equal += valid & (a == today)
            else:
                better = valid & ((a > best) if maximum else (a < best))
                best[better] = a[better]
                position[better] = offset + 1
        if op == 'ts_rank':
            best = np.where(count == 1, 0.5, (less + 0.5 * (equal - 1)) / np.maximum(count - 1, 1))
        elif op in ('ts_argmax', 'ts_argmin'):
            best = position
        out[start:stop] = np.where(valid & (count >= (3 * days + 4) // 5), best, np.nan)
    return out


def ranks(x):
    if len(x) < 2:
        return np.full(len(x), 0.5)
    order = np.argsort(x, kind='mergesort')
    ordered = x[order]
    starts = np.flatnonzero(np.r_[True, ordered[1:] != ordered[:-1]])
    stops = np.r_[starts[1:], len(x)]
    result = np.empty(len(x))
    result[order] = np.repeat((starts + stops - 1) / (2.0 * (len(x) - 1)), stops - starts)
    return result


def mad_clip(x):
    mid = np.median(x)
    mad = np.median(np.abs(x - mid))
    if mad <= 1e-12:
        return np.array(x, dtype=float, copy=True)
    radius = 3.0 * 1.4826 * mad
    return np.clip(x, mid - radius, mid + radius)


def cross(x, mask, op, group=None):
    out = np.full(x.shape, np.nan)
    for t, (row, values, universe) in enumerate(zip(out, x, mask)):
        valid = universe & np.isfinite(values)
        if op in INDUSTRY:
            labels = np.asarray(group[t])
            valid &= (labels >= 0) & (labels != 65535)
            ids = labels[valid].astype(int)
            counts = np.bincount(ids)
            sums = np.bincount(ids, weights=values[valid])
            row[valid] = np.where(counts[ids] < 2, 0., values[valid] - sums[ids] / counts[ids])
            continue
        sample = values[valid]
        if len(sample) < 2:
            if op == 'cs_zscore':
                row[valid] = 0.0
        elif op == 'cs_rank':
            row[valid] = ranks(sample)
        elif op == 'cs_scale':
            norm = ordered_sum(np.abs(sample))
            if norm > 1e-24:
                row[valid] = sample / norm
        else:
            clipped = mad_clip(sample)
            scale = max(float(np.max(np.abs(clipped))), 1e-12)
            scaled = clipped / scale
            centered = scaled - ordered_sum(scaled) / len(scaled)
            std = sqrt(ordered_sum(centered * centered) / len(scaled))
            row[valid] = centered / std if std * scale > 1e-12 else 0.0
    return out


def pearson(x, y):
    dx = x - ordered_sum(x) / len(x)
    dy = y - ordered_sum(y) / len(y)
    den = sqrt(ordered_sum(dx * dx) * ordered_sum(dy * dy))
    return float(np.clip(ordered_sum(dx * dy) / den, -1, 1)) if den > 1e-12 else 0.0


def sort_key(security):
    code, suffix = security.split('.')
    return code, 0 if suffix in ('SH', 'XSHG') else 1


def settings(run):
    config = dict(universe='000300.SH', min_list_days=60, exec_price='open', truncation=0.08,
                  decay=1, booksize=10000000.0, ic_horizon=1, quantiles=True)
    config.update(run)
    etf = config['universe'] == 'all-etf'
    config['neutralize'] = config.get('neutralize') or ('market' if etf else 'sector')
    for key in ('start_date', 'end_date'):
        if date(*map(int, config[key].split('-'))).isoformat() != config[key]:
            raise ValueError('Invalid date ' + config[key])
    if (config['end_date'] < config['start_date'] or not 0 <= config['truncation'] <= 0.5
            or not 0 <= config['decay'] <= 60 or not 1 <= config['ic_horizon'] <= 60
            or not math.isfinite(config['booksize']) or config['booksize'] <= 0
            or config['min_list_days'] < 0 or config['exec_price'] not in ('open', 'vwap')
            or config['universe'] not in ('000300.SH', 'all-stock', 'all-etf')
            or config['neutralize'] not in ('none', 'market', 'sector', 'industry')
            or (etf and config['neutralize'] in ('sector', 'industry'))):
        raise ValueError('Invalid evaluation configuration')
    return config


def panel_window(calendar, config, warmup_days):
    start = int(np.searchsorted(calendar, config['start_date']))
    stop = int(np.searchsorted(calendar, config['end_date'], side='right'))
    if stop - start < 2 or start == 0:
        raise ValueError('Evaluation requires two trading dates and a prior observation')
    obs = max(0, start - max(config['decay'], 1))
    load = max(0, obs - warmup_days)
    return slice(load, stop), obs - load, start - obs - 1


def snapshot_dates(dates, obs, config):
    if config.get('snapshot_dates') is not None:
        return config['snapshot_dates']
    candidates = dates[max(obs, np.searchsorted(dates, config['start_date'])):-2]
    if not len(candidates):
        return []
    indices = np.linspace(0, len(candidates) - 1, min(5, len(candidates))).astype(int)
    return [str(candidates[i]) for i in indices]


def required_bars(fields, price_modes):
    columns = {'open', 'close', 'volume', 'limit_up', 'limit_down'}
    columns.update(set(fields) & {'high', 'low', 'pre_close', 'amount'})
    if 'vwap' in fields or 'vwap' in price_modes:
        columns.update(('low', 'high', 'amount'))
    return columns


class MarketPanel:
    def __init__(self, dates, codes, listing, delisting, bars, fields, exec_price):
        self.dates, self.codes = dates, codes
        days = np.asarray(dates, dtype='datetime64[D]')[:, None]
        age = (days - np.asarray(listing, dtype='datetime64[D]')).astype(np.int32)
        self.delisted = days >= np.asarray(delisting, dtype='datetime64[D]')
        self.listed = (age >= 0) & ~self.delisted
        present = self.listed & (bars['status'] != 0)
        self.trading = present & (bars['status'] == 1)
        with np.errstate(invalid='ignore'):
            executes = self.trading & (bars['volume'] > 0)
        self.suspended = ~self.delisted & ~executes
        self.normal = present & bars['normal']
        self.adj_factor = factor = bars['factor']
        close = bars['close'] * factor
        last = np.full(len(codes), np.nan)
        self.prices = np.empty(executes.shape)
        if exec_price == 'vwap' or 'vwap' in fields:
            with np.errstate(divide='ignore', invalid='ignore'):
                vwap = np.minimum(np.maximum(bars['amount'] / bars['volume'], bars['low']), bars['high']) * factor
        if exec_price == 'vwap':
            price, buy, sell = vwap, bars['low'], bars['high']
        else:
            price, buy, sell = bars['open'] * factor, bars['open'], bars['open']
        for i in range(len(dates)):
            np.copyto(last, close[i], where=executes[i])
            self.prices[i] = np.where(executes[i], price[i], last)
        limited = self.trading & bars['has_limit']
        with np.errstate(invalid='ignore'):
            self.up = executes & limited & (buy >= bars['limit_up'] - 1e-9)
            self.down = executes & limited & (sell <= bars['limit_down'] + 1e-9)
        self.age = age
        self.fields = {}
        for name in fields:
            if name in ('open', 'high', 'low', 'close', 'raw_close', 'pre_close', 'amount', 'cap', 'circ_cap'):
                values = bars['close' if name == 'raw_close' else name]
                if FIELDS[name] == 'adj_price':
                    values = close if name == 'close' else values * factor
                values = np.where(self.trading, values, np.nan)
            elif name.startswith('bench_'):
                values = bars[name]
            elif name == 'list_days':
                values = np.where(self.listed, age, np.nan)
            elif name in ('has_price_limit', 'is_st'):
                key = 'has_limit' if name == 'has_price_limit' else name
                values = np.where(present, bars[key], MISSING).astype(np.uint8)
            elif name in ('limit_up', 'limit_down'):
                values = np.where(limited, bars[name], np.nan)
            elif name == 'vwap':
                values = np.where(executes, vwap, np.nan)
            elif name == 'volume':
                values = np.where(self.trading, bars['volume'] / factor, np.nan)
            else:
                raise ValueError('No market data source for field ' + name)
            self.fields[name] = values

    def universe(self, config, membership):
        if config['universe'] == '000300.SH':
            return self.trading & membership
        return self.trading & membership & (self.age >= config['min_list_days'])


def demean(values, groups, capped):
    for ids in groups:
        free = ids[~capped[ids]]
        if len(free):
            values[free] -= ordered_sum(values[ids]) / len(free)


def normalize(values):
    norm = ordered_sum(np.abs(values))
    if norm > 1e-24:
        values /= norm
    else:
        values.fill(0.0)


def truncate(weights, members, groups, tau):
    if tau <= 0:
        return
    capped = np.zeros(weights.shape, dtype=bool)
    for _ in range(5):
        change = members[~capped[members] & (np.abs(weights[members]) > tau + 1e-12)]
        if not len(change):
            break
        weights[change] = np.copysign(tau, weights[change])
        capped[change] = True
        cap_abs = ordered_sum(np.abs(weights[capped]))
        if cap_abs >= 1.0 - 1e-12:
            break
        demean(weights, groups, capped)
        free = members[~capped[members]]
        norm = ordered_sum(np.abs(weights[free]))
        if norm <= 1e-24:
            break
        weights[free] *= (1.0 - cap_abs) / norm
    np.clip(weights, -tau, tau, out=weights)


def execute(target, previous, flags, stats=None):
    delisted, suspended, up, down = flags
    delta = target - previous
    buy = up & (delta > 1e-9)
    sell = down & (delta < -1e-9)
    if stats is not None:
        stats['intended_buy_amt'] = ordered_sum(delta[delta > 0], stats['intended_buy_amt'])
        stats['blocked_buy_amt'] = ordered_sum(delta[buy], stats['blocked_buy_amt'])
        stats['limit_up_blocked_count'] += int(buy.sum())
        stats['limit_down_blocked_count'] += int(sell.sum())
        stats['suspended_blocked_count'] += int((suspended & (np.abs(delta) > 1e-9)).sum())
    return np.where(delisted, 0.0, np.where(suspended | buy | sell, previous, target))


def moments(values):
    values = np.asarray(values)
    avg = ordered_sum(values) / len(values)
    diff = values - avg
    std = sqrt(ordered_sum(diff * diff) / (len(values) - 1)) if len(values) > 1 else None
    return avg, std


def ic_summary(values, horizon):
    periods = len(values)
    avg, std = moments(values) if periods else (None, None)
    ir = avg / std if std is not None and std > 1e-15 else None
    return dict(periods=periods, mean=avg, std=std, ir=ir,
                annualized_ir=ir * sqrt(ANN / horizon) if ir is not None else None,
                t_stat=ir * sqrt(periods) if ir is not None else None,
                win_rate=np.count_nonzero(np.asarray(values) > 0) / periods if periods else None)


def portfolio(rows, book, skip_build):
    pnl = np.asarray([r['excess_pnl'] for r in rows])
    raw = np.asarray([r['raw_pnl'] for r in rows])
    two_sided = np.asarray([r['two_sided_turnover'] for r in rows])[int(skip_build):]
    avg, vol = moments(pnl / book)
    ir = avg / vol * sqrt(ANN) if vol is not None and vol > 1e-15 else None
    total = ordered_sum(pnl)
    annual = total / book / len(rows) * ANN
    peak = cumulative = drawdown = 0.0
    duration = longest = 0
    for value in pnl:
        cumulative += float(value)
        peak = max(peak, cumulative)
        drawdown = max(drawdown, (peak - cumulative) / book)
        duration = duration + 1 if cumulative < peak - 1e-12 else 0
        longest = max(longest, duration)
    turnover = ordered_sum(two_sided) / len(two_sided) if len(two_sided) else None
    traded = ordered_sum(two_sided * book)
    return dict(excess_pnl=total, total_excess_return=total / book,
                ann_excess_return=annual, ann_raw_return=ordered_sum(raw) / book / len(rows) * ANN,
                ann_excess_vol=vol * sqrt(ANN) if vol is not None else None, ir=ir,
                max_drawdown=drawdown, max_dd_days=longest, calmar=annual / drawdown if drawdown > 1e-15 else None,
                win_days_ratio=np.count_nonzero(pnl > 0) / len(rows),
                avg_long_count=sum(r['long_count'] for r in rows) / len(rows),
                avg_pool_count=sum(r['pool_count'] for r in rows) / len(rows),
                one_sided_turnover=turnover / 2 if turnover is not None else None,
                two_sided_turnover=turnover,
                margin_bps=ordered_sum(pnl[int(skip_build):]) / traded * 10000 if traded > 1e-12 else None,
                fitness=ir * sqrt(abs(annual) / max(turnover, 0.125)) if ir is not None and turnover is not None else None)


def summarize(daily, ic, quantile_series, stats, book, horizon):
    yearly = []
    for year, subset in groupby(daily, lambda r: int(r['date'][:4])):
        rows = list(subset)
        yearly.append(dict(portfolio(rows, book, not yearly), year=year, trading_days=len(rows)))
    quantiles = None
    if quantile_series:
        buckets = []
        for i, series in enumerate(quantile_series):
            avg, vol = moments(series)
            buckets.append(dict(label='Q{}'.format(i + 1), ann_excess_return=avg * ANN,
                                ir=avg / vol * sqrt(ANN) if vol is not None and vol > 1e-15 else None))
        returns = np.asarray([b['ann_excess_return'] for b in buckets])
        quantiles = dict(buckets=buckets, top_bottom_spread_ann=float(returns[0] - returns[-1]),
                         monotonicity=pearson(ranks(returns), np.asarray([1., .75, .5, .25, 0.])))
    return dict(ic=ic_summary([r['ic'] for r in ic], horizon),
                rank_ic=ic_summary([r['rank_ic'] for r in ic], horizon),
                portfolio=portfolio(daily, book, True), yearly_breakdown=yearly, quantiles=quantiles,
                constraints=stats, daily=daily, ic_series=ic)


def period_returns(a, b):
    with np.errstate(invalid='ignore', over='ignore', divide='ignore'):
        returns = np.divide(b, a, out=np.full(a.shape, np.nan), where=(a > 0) & np.isfinite(a) & (b > 0)) - 1.0
    returns[~np.isfinite(returns)] = np.nan
    return returns


def simulate(panel, signal, universe, normal, groups_by_day, obs, first, config):
    n = len(panel.codes)
    book, tau, decay, horizon = (config[k] for k in ('booksize', 'truncation', 'decay', 'ic_horizon'))
    neutral = config['neutralize'] != 'none'
    selected_dates = set(snapshot_dates(panel.dates, obs, config))
    prev = np.zeros(n)
    quantile_prev = np.zeros((5, n)) if config['quantiles'] else []
    quantile_series = [[] for _ in quantile_prev]
    ungrouped = np.zeros(n, dtype=np.int16)
    last_group = np.full(n, -1, dtype=int)
    uncapped = np.zeros(n, dtype=bool)
    history = deque(maxlen=max(decay, 1))
    daily, ic, snapshots = [], [], {}
    cumulative = 0.0
    stats = dict(limit_up_blocked_count=0, limit_down_blocked_count=0, suspended_blocked_count=0,
                 blocked_buy_amt=0.0, intended_buy_amt=0.0, limit_up_blocked_ratio=0.0)
    for row in range(obs, len(panel.dates) - 2):
        group = groups_by_day[row] if groups_by_day is not None else ungrouped
        members = np.flatnonzero(universe[row] & normal[row] & np.isfinite(signal[row]) & (group >= 0))
        ids = members[np.argsort(group[members], kind='mergesort')]
        groups = np.split(ids, np.flatnonzero(group[ids][1:] != group[ids][:-1]) + 1) if len(ids) else []
        corrections = groups if neutral else ()
        alpha = np.zeros(n)
        alpha[members] = signal[row, members]
        demean(alpha, corrections, uncapped)
        obs_date = str(panel.dates[row])
        if obs_date in selected_dates:
            snapshots[obs_date] = {panel.codes[i]: float(alpha[i]) for i in members}
        weights = alpha.copy()
        normalize(weights)
        truncate(weights, members, corrections, tau)
        if decay > 1:
            history.appendleft(weights)
            weights = np.zeros(n)
            denom = decay * (decay + 1) / 2
            for k, past in enumerate(history):
                weights[members] += past[members] * (decay - k) / denom
            demean(weights, corrections, uncapped)
            normalize(weights)
        period = row - obs - first
        if period < 0:
            continue
        t = row + 1
        flags = panel.delisted[t], panel.suspended[t], panel.up[t], panel.down[t]
        returns = period_returns(panel.prices[t], panel.prices[t + 1])
        if period % horizon == 0 and t + horizon < len(panel.dates):
            forward = returns if horizon == 1 else period_returns(panel.prices[t], panel.prices[t + horizon])
            eligible = ~flags[0] & ~flags[1] & ~flags[2] & np.isfinite(forward)
            sample = members[eligible[members]]
            if len(sample) >= 10:
                x, y = alpha[sample], forward[sample]
                ic.append(dict(obs_date=obs_date, sample_count=len(sample), ic=pearson(mad_clip(x), y),
                               rank_ic=pearson(ranks(x), ranks(y))))
        returns[~np.isfinite(returns)] = 0.0
        pool = ordered_sum(returns[members]) / max(1, len(members))
        active_groups = np.where(group >= 0, group, last_group)
        excess = returns - pool
        for ids in groups:
            same = active_groups == group[ids[0]]
            excess[same] = returns[same] - ordered_sum(returns[ids]) / len(ids)
        last_group[group >= 0] = group[group >= 0]
        weights = np.maximum(weights, 0.0)
        positive = ordered_sum(weights)
        cap = min(2 * tau, 1.0) if tau > 0 else 1.0
        target = book * np.minimum(weights / positive, cap) if positive > 1e-24 else np.zeros(n)
        actual = execute(target, prev, flags, stats)
        traded = ordered_sum(np.abs(actual - prev))
        prev = actual
        pnl = ordered_sum(actual * excess)
        cumulative += pnl
        daily.append(dict(date=str(panel.dates[t]), excess_pnl=pnl, cum_excess_pnl=cumulative,
                          raw_pnl=ordered_sum(actual * returns), one_sided_turnover=traded / (2 * book),
                          two_sided_turnover=traded / book, long_count=int((actual > 1e-9).sum()),
                          pool_count=len(members)))
        if config['quantiles']:
            order = members[np.lexsort((members, -alpha[members]))]
            for q in range(5):
                target = quantile_prev[q]
                if len(order) >= 5:
                    bucket = order[q * len(order) // 5:(q + 1) * len(order) // 5]
                    target = np.zeros(n)
                    target[bucket] = book / len(bucket)
                quantile_prev[q] = execute(target, quantile_prev[q], flags)
                quantile_series[q].append(ordered_sum(quantile_prev[q] * excess) / book)
    if stats['intended_buy_amt'] > 0:
        stats['limit_up_blocked_ratio'] = stats['blocked_buy_amt'] / stats['intended_buy_amt']
    return dict(summarize(daily, ic, quantile_series, stats, book, horizon), snapshots=snapshots)
