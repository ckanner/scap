"""Independent invocation-v1 schema and exact closed-prefix arithmetic."""
import re

import spec

U64_MAX = (1 << 64) - 1


class Invalid(ValueError):
    def __init__(self, rule):
        self.rule = rule
        super().__init__(rule)


def require(value, rule):
    if not value:
        raise Invalid(rule)


def shape(value, keys, rule):
    require(type(value) is dict and set(value) == set(keys), rule)


def number(value):
    require(type(value) is str and re.fullmatch(r'0|[1-9][0-9]*', value) is not None
            and len(value) <= 20 and int(value) <= U64_MAX, 'invocation-integer')
    return int(value)


def histogram(buckets, count, total):
    require(type(buckets) is list and len(buckets) == len(spec.BUCKETS_NS),
            'invocation-bucket-shape')
    values = [number(value) for value in buckets]
    require(sum(values) == count, 'invocation-histogram-denominator')
    lower = (0, *(bound + 1 for bound in spec.BUCKETS_NS[:-1]))
    require(sum(value * bound for value, bound in zip(values, lower)) <= total
            <= sum(value * bound for value, bound in zip(values, spec.BUCKETS_NS)),
            'invocation-duration-range')
    return values


def parse(value):
    shape(value, ('version', 'valid', 'unit', 'histogram_upper_bounds_ns', 'cohorts'),
          'invocation-shape')
    require(type(value['version']) is int and value['version'] == 1
            and type(value['valid']) is bool and value['unit'] == 'nanoseconds',
            'invocation-version')
    require(value['histogram_upper_bounds_ns'] == [str(bound) for bound in spec.BUCKETS_NS],
            'invocation-bounds')
    require(value['valid'], 'invocation-invalid')
    require(type(value['cohorts']) is list and len(value['cohorts']) == len(spec.COHORTS),
            'invocation-cohorts')
    result = {}
    for name, cohort in zip(spec.COHORTS, value['cohorts']):
        counts = ('started', 'returned', 'incomplete', 'active', 'observed_ns', 'returned_ns')
        shape(cohort, ('cohort', *counts, 'buckets', 'stages'), 'invocation-cohort-shape')
        require(cohort['cohort'] == name, 'invocation-cohorts')
        parsed = {key: number(cohort[key]) for key in counts}
        closed = parsed['returned'] + parsed['incomplete']
        require(parsed['started'] == closed + parsed['active'], 'invocation-root-conservation')
        require(parsed['returned_ns'] <= parsed['observed_ns'], 'invocation-returned-prefix')
        if not parsed['incomplete']:
            require(parsed['returned_ns'] == parsed['observed_ns'], 'invocation-returned-prefix')
        parsed['buckets'] = histogram(cohort['buckets'], parsed['returned'], parsed['returned_ns'])
        require(type(cohort['stages']) is list and len(cohort['stages']) == len(spec.STAGES),
                'invocation-stages')
        parsed['stages'] = {}
        for label, stage in zip(spec.STAGES, cohort['stages']):
            fields = ('calls', 'returned', 'censored', 'reached_invocations',
                      'inclusive_ns', 'returned_inclusive_ns', 'exclusive_ns')
            shape(stage, ('stage', *fields, 'buckets'), 'invocation-stage-shape')
            require(stage['stage'] == label, 'invocation-stages')
            item = {key: number(stage[key]) for key in fields}
            require(item['calls'] == item['returned'] + item['censored'], 'invocation-stage-conservation')
            require(item['reached_invocations'] <= min(item['calls'], closed)
                    and (item['calls'] == 0) == (item['reached_invocations'] == 0),
                    'invocation-reached-denominator')
            require(item['exclusive_ns'] <= item['inclusive_ns']
                    and item['returned_inclusive_ns'] <= item['inclusive_ns'], 'invocation-stage-prefix')
            if not item['censored']:
                require(item['returned_inclusive_ns'] == item['inclusive_ns'], 'invocation-stage-prefix')
            item['buckets'] = histogram(stage['buckets'], item['returned'], item['returned_inclusive_ns'])
            parsed['stages'][label] = item
        require(sum(stage['exclusive_ns'] for stage in parsed['stages'].values()) == parsed['observed_ns'],
                'invocation-exclusive-conservation')
        other = parsed['stages']['other']
        require(other['calls'] == other['reached_invocations'] == closed
                and other['returned'] == parsed['returned'] and other['censored'] == parsed['incomplete']
                and other['inclusive_ns'] == parsed['observed_ns']
                and other['returned_inclusive_ns'] == parsed['returned_ns'], 'invocation-other-root')
        result[name] = parsed
    return result


def quiescent(value):
    return all(cohort['active'] == 0 for cohort in value.values())


def subtract(before, after):
    if type(before) is int and type(after) is int:
        require(after >= before, 'invocation-counter-regression')
        return after - before
    if type(before) is list and type(after) is list and len(before) == len(after):
        return [subtract(left, right) for left, right in zip(before, after)]
    require(type(before) is dict and type(after) is dict and set(before) == set(after),
            'invocation-delta-shape')
    return {key: subtract(before[key], after[key]) for key in before}


def complete(value):
    require(quiescent(value), 'invocation-nonquiescent')
    require(all(cohort['incomplete'] == 0 and all(stage['censored'] == 0
                for stage in cohort['stages'].values()) for cohort in value.values()),
            'invocation-partial-attribution')


def bind(value, lifecycle):
    """Closed roots count actual calls; group member times are never replicated."""
    complete(value)
    single, grouped = (value[name] for name in spec.COHORTS)
    groups = lifecycle['groups']
    invocations = lifecycle['lanes']['data']['intervals']['invocation']['completed']
    require(grouped['started'] == groups['attempts'], 'invocation-group-denominator')
    require(single['started'] + groups['consumed'] == invocations,
            'invocation-single-denominator')
    return {'single_execute': single['started'], 'group_attempt': grouped['started'],
            'consumed_members': groups['consumed'], 'data_invocation_completed': invocations}


def cohort(before, after, lifecycle):
    complete(before)
    complete(after)
    delta = subtract(before, after)
    bind(delta, lifecycle)
    # Revalidate bucket ranges on the difference, not just cumulative snapshots.
    for value in delta.values():
        closed = value['returned'] + value['incomplete']
        require(value['started'] == closed and sum(item['exclusive_ns'] for item in value['stages'].values())
                == value['observed_ns'], 'invocation-exclusive-conservation')
        histogram([str(item) for item in value['buckets']], value['returned'], value['returned_ns'])
        for stage in value['stages'].values():
            require(stage['reached_invocations'] <= min(stage['calls'], closed)
                    and (stage['calls'] == 0) == (stage['reached_invocations'] == 0),
                    'invocation-reached-denominator')
            require(stage['exclusive_ns'] <= stage['inclusive_ns'], 'invocation-stage-prefix')
            histogram([str(item) for item in stage['buckets']], stage['returned'], stage['returned_inclusive_ns'])
    return delta
