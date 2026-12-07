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
FIELDS = {
    'adj_open': 'adj_price', 'adj_high': 'adj_price', 'adj_low': 'adj_price',
    'adj_close': 'adj_price', 'adj_vwap': 'adj_price', 'adj_volume': 'volume',
    'amount': 'amount', 'raw_close': 'raw_price', 'pre_close': 'raw_price',
    'limit_up': 'raw_price', 'limit_down': 'raw_price', 'has_price_limit': 'bool',
    'is_st': 'bool', 'list_days': 'number', 'bench_close': 'adj_price', 'bench_amount': 'amount',
}
IDENT = r'[A-Za-z_][A-Za-z_0-9]*'
NUMBER = r'[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?'
TOKEN = re.compile(r'\s*(%s|%s|>=|<=|&&|\|\||[()+*/!,<>-])' % (NUMBER, IDENT), re.ASCII)
PRECEDENCE = {op: level for level, ops in enumerate(
    ('||', '&&', '> >= < <=', '+ -', '* /'), 1) for op in ops.split()}
COMPARISONS = {'>': np.greater, '>=': np.greater_equal, '<': np.less, '<=': np.less_equal}
ROLLING = set('ts_delay ts_delta ts_ret ts_mean ts_std ts_max ts_min ts_decay_linear ts_rank ts_corr'.split())
CROSS = {'cs_rank', 'cs_zscore', 'cs_scale'}
FUNCTIONS = {name: 1 for name in CROSS | {'abs', 'sign', 'log1p', 'sqrt'}}
FUNCTIONS.update({name: 2 for name in ROLLING | {'max', 'min', 'power'}})
FUNCTIONS.update(ts_corr=3, clip=3, where=3)


def numeric_literal(raw, toml=False):
    value = raw.replace('_', '') if toml else raw
    if toml and re.fullmatch(r'0(?:x[0-9a-fA-F]+|o[0-7]+|b[01]+)', value):
        result = int(value, 0)
    elif re.fullmatch(r'[+-]?[0-9]+', value):
        result = int(value)
    elif re.fullmatch(r'[+-]?(?:' + NUMBER + r'|\.[0-9]+)(?:[eE][+-]?[0-9]+)?', value):
        result = float(value)
    else:
        raise ValueError('Invalid numeric literal ' + raw)
    if not math.isfinite(result) or (isinstance(result, int) and not -2**63 <= result < 2**63):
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
            adjacent = self.tokens[self.pos][1] == offset + 1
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
            node = (token,) + tuple(args)
        elif re.fullmatch(IDENT, token):
            node = ('name', token)
        else:
            raise ValueError('Expected expression at offset {}'.format(offset))
        while self.peek() in PRECEDENCE and PRECEDENCE[self.peek()] >= precedence:
            op, _ = self.take()
            node = (op, node, self.parse(PRECEDENCE[op] + 1))
        return node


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

        unit = None
        if op in ROLLING:
            window = expr[-1]
            days = window[1] if window[0] == 'constant' else params.get(window[1]) if window[0] == 'name' else None
            if type(days) is not int or not 1 <= days <= 252:
                raise ValueError('Window requires an integer literal or parameter in 1..252')
            if numeric and all(n[2] > 0 for n in inputs[:-1]):
                warmup += days
                unit = 'number' if op in ('ts_ret', 'ts_rank', 'ts_corr') else first
        elif op in CROSS and shape == 2 and first in ('number', 'amount', 'raw_price'):
            unit = 'number'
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
    if nodes[output][2:4] != (2, 'number'):
        raise ValueError('Expected final (Panel, Number) output')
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
                if type(result) != type(params[key]):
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

    def evaluate(self, fields, mask):
        values = {}
        uses = self.uses.copy()
        with np.errstate(invalid='ignore', divide='ignore', over='ignore'):
            for i, (op, arg, _, _, _) in enumerate(self.nodes):
                if not uses[i]:
                    continue
                if op == 'field':
                    value = np.asarray(fields[arg])
                    if arg.startswith('bench_'):
                        value = value.reshape(-1, 1)
                elif op == 'constant':
                    value = float(arg)
                else:
                    value = evaluate_op(op, [values[j] for j in arg], mask)
                    for j in arg:
                        uses[j] -= 1
                        if not uses[j]:
                            del values[j]
                values[i] = value
        return values[self.output]


def evaluate_op(op, args, mask):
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
    if op == 'log1p':
        return np.where(x > -1, np.log1p(x), np.nan)
    if op == 'power':
        value = np.where(x == 0, np.where(y > 0, 0.0, np.nan), np.sign(x) * np.power(np.abs(x), y))
        return np.where(np.isnan(x) | np.isnan(y), np.nan, value)
    if op in COMPARISONS:
        return np.where(np.isnan(x) | np.isnan(y), MISSING, COMPARISONS[op](x, y)).astype(np.uint8)
    if op in ('&&', '||', '!'):
        if op == '!':
            return np.where(x == MISSING, MISSING, x == FALSE).astype(np.uint8)
        result = (x == TRUE) & (y == TRUE) if op == '&&' else (x == TRUE) | (y == TRUE)
        return np.where((x == MISSING) | (y == MISSING), MISSING, result).astype(np.uint8)
    if op == 'where':
        return np.where(x == MISSING, np.nan, np.where(x == TRUE, y, args[2]))
    if op in CROSS:
        return cross(x, mask, op)
    return rolling(x, int(args[-1]), op, y if op == 'ts_corr' else None)


def ordered_sum(values, initial=0.0):
    if not len(values):
        return initial
    if initial != 0.0:
        values = np.concatenate(([initial], values))
    return float(np.add.accumulate(values)[-1])


def rolling(x, days, op, y=None):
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
    min_count = max((3 * days + 4) // 5, 3 if op in ('ts_std', 'ts_corr') else 1)
    for start in range(days - 1, len(x), 64):
        stop = min(start + 64, len(x))
        today = x[start:stop]
        shape = today.shape
        count = np.zeros(shape, dtype=np.int16)
        total, weights = np.zeros(shape), np.zeros(shape)
        equal, less = np.zeros_like(count), np.zeros_like(count)
        base_x, base_y = np.zeros(shape), np.zeros(shape)
        sum_y = np.zeros(shape)
        stable = op in ('ts_mean', 'ts_std', 'ts_corr')
        if op in ('ts_min', 'ts_max'):
            total.fill(np.inf if op == 'ts_min' else -np.inf)
        windows = []
        for offset in range(days):
            left = start - days + 1 + offset
            a = x[left:left + len(today)]
            b = y[left:left + len(today)] if y is not None else None
            valid = np.isfinite(a)
            if b is not None:
                valid &= np.isfinite(b)
            first = valid & (count == 0)
            count += valid
            if stable:
                base_x[first] = a[first]
                total += np.where(valid, a - base_x, 0.0)
                if b is not None:
                    base_y[first] = b[first]
                    sum_y += np.where(valid, b - base_y, 0.0)
                if op != 'ts_mean':
                    windows.append((a, b, valid))
            elif op == 'ts_rank':
                less += valid & (a < today)
                equal += valid & (a == today)
            elif op == 'ts_decay_linear':
                total += np.where(valid, a * (offset + 1), 0.0)
                weights += valid * (offset + 1)
            elif op == 'ts_min':
                np.minimum(total, np.where(valid, a, np.inf), out=total)
            elif op == 'ts_max':
                np.maximum(total, np.where(valid, a, -np.inf), out=total)
        valid = (count >= min_count) & valid
        if op == 'ts_rank':
            total = np.where(count == 1, 0.5, (less + 0.5 * (equal - 1)) / np.maximum(count - 1, 1))
        elif op == 'ts_decay_linear':
            total /= np.maximum(weights, 1)
        elif stable:
            mx = total / np.maximum(count, 1)
            if op == 'ts_mean':
                total = base_x + mx
            else:
                my = sum_y / np.maximum(count, 1)
                xx, yy, xy = np.zeros(shape), np.zeros(shape), np.zeros(shape)
                for a, b, present in windows:
                    u = np.where(present, a - base_x - mx, 0.0)
                    xx += u * u
                    if b is not None:
                        v = np.where(present, b - base_y - my, 0.0)
                        yy += v * v
                        xy += u * v
                df = np.maximum(count - 1, 1)
                if y is None:
                    total = np.sqrt(xx / df)
                else:
                    valid &= (xx / df > 1e-24) & (yy / df > 1e-24)
                    total[valid] = np.clip(xy[valid] / np.sqrt(xx[valid]) / np.sqrt(yy[valid]), -1, 1)
        out[start:stop][valid] = total[valid]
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
    radius = 3.0 * 1.4826 * np.median(np.abs(x - mid))
    return np.clip(x, mid - radius, mid + radius)


def cross(x, mask, op):
    out = np.full(x.shape, np.nan)
    for row, values, universe in zip(out, x, mask):
        valid = universe & np.isfinite(values)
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
            centered = clipped - ordered_sum(clipped) / len(clipped)
            std = sqrt(ordered_sum(centered * centered) / (len(clipped) - 1))
            row[valid] = centered / std if std > 1e-12 else 0.0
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
    for name in fields:
        if name in ('adj_high', 'adj_low'):
            columns.add(name[4:])
        elif name == 'pre_close':
            columns.add(name)
        elif name == 'amount':
            columns.add(name)
    if 'adj_vwap' in fields or 'vwap' in price_modes:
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
        factor = bars['factor']
        close = bars['close'] * factor
        last = np.full(len(codes), np.nan)
        self.prices = np.empty(executes.shape)
        if exec_price == 'vwap' or 'adj_vwap' in fields:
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
        raw = {'adj_open': 'open', 'adj_high': 'high', 'adj_low': 'low', 'adj_close': 'close',
               'raw_close': 'close', 'pre_close': 'pre_close', 'amount': 'amount'}
        for name in fields:
            if name in raw:
                values = bars[raw[name]]
                if name.startswith('adj_'):
                    values = close if name == 'adj_close' else values * factor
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
            elif name == 'adj_vwap':
                values = np.where(executes, vwap, np.nan)
            else:
                values = np.where(self.trading, bars['volume'] / factor, np.nan)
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
                         monotonicity_corr=pearson(ranks(returns), np.asarray([1., .75, .5, .25, 0.])))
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
