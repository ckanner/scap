"""Offline contract tests; no cloud credentials or network calls are made."""
from __future__ import annotations

import copy
from contextlib import redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest

import check_inputs as check


def template():
    return json.loads(Path(__file__).with_name('target-profile.example.json').read_text())


def complete(directory):
    value = template()
    value['target'].update(account_id='123456789012', region='us-east-1', bucket='scap-qualified-fixture',
                           endpoint='https://s3.us-east-1.amazonaws.com', versioning='enabled',
                           default_encryption='SSE-S3')
    value['namespace'].update(deployment='1', tenant='2', database_ids=['3', '4'], worker_instance_ids=['5', '6'])
    value['identities'].update(writer_role_arn='arn:aws:iam::123456789012:role/scap-writer',
                               gc_role_arn='arn:aws:iam::123456789012:role/scap-gc')
    value['candidate'].update(source_commit='a'*40, binary_sha256='b'*64, source_manifest_sha256='c'*64)
    for name in check.ARTIFACTS:
        body=(name+' synthetic input, not actual authority\n').encode()
        (directory/(name+'.txt')).write_bytes(body)
        value['artifacts'][name]={'path': name+'.txt', 'sha256': hashlib.sha256(body).hexdigest()}
    value['budget'].update({key: 1000 for key in check.BUDGETS})
    value['budget'].update(max_wall_seconds=3600, cleanup_seconds=60, max_spend_usd='10.00')
    value['slo'].update({key: 10 for key in check.SLONUMBERS})
    value['slo'].update(sustained_seconds=600, maximum_unknown_parts_per_million=0,
                         cost_per_million_original_ack_usd='1.00')
    return value


class InputContractTests(unittest.TestCase):
    def test_template_reports_missing_target_and_never_claims_actual(self):
        result=check.Inputs(Path(__file__).parent).check(template())
        self.assertEqual(result['status'], 'INPUTS_INCOMPLETE_NOT_RUN')
        for name in ('target.account_id', 'target.region', 'budget.max_spend_usd', 'slo.p99_ms',
                     'namespace.database_ids', 'artifacts.authorization.path'):
            self.assertIn(name, result['missing'])
        self.assertFalse(result['credentials_read'])
        self.assertEqual(result['actual_network_requests'], 0)
        self.assertEqual(result['aws_standard'], 'NOT_RUN')

    def test_complete_input_still_does_not_mean_aws_or_time_or_slo_pass(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory=Path(temporary);value=complete(directory)
            for encryption in ('SSE-S3', 'SSE-KMS'):
                value['target']['default_encryption']=encryption
                value['target']['kms_key_arn']=None if encryption=='SSE-S3' else 'arn:aws:kms:us-east-1:123456789012:key/example-key'
                result=check.Inputs(directory).check(value)
                self.assertEqual(result['status'], 'INPUTS_COMPLETE_NOT_RUN')
                self.assertEqual(result['missing'], [])
                self.assertEqual(len(result['bound_artifacts']), 7)
                for field in ('aws_standard','production_slo','qualified_time_actual'):
                    self.assertEqual(result[field],'NOT_RUN')

    def test_qualifying_a_time_profile_only_binds_input_bytes(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory=Path(temporary);value=complete(directory)
            value['time_source']={'mode':'qualified','profile':None}
            self.assertIn('time_source.profile',check.Inputs(directory).check(value)['missing'])
            value['time_source']['profile']=value['artifacts']['deployment']
            self.assertEqual(check.Inputs(directory).check(value)['qualified_time_actual'],'NOT_RUN')

    def test_cross_account_region_scope_and_budget_changes_are_rejected(self):
        changes=(
            ('target','endpoint','http://s3.us-east-1.amazonaws.com'),
            ('target','endpoint','https://s3.eu-west-1.amazonaws.com'),
            ('target','bucket','bucket--x-s3'),
            ('target','storage_class','EXPRESS_ONEZONE'),
            ('namespace','deployment','01'),
            ('namespace','tenant',True),
            ('namespace','database_ids',['3','3']),
            ('namespace','worker_instance_ids',['18446744073709551616']),
            ('namespace','use_allocator',True),
            ('identities','gc_role_arn','arn:aws:iam::999999999999:role/gc'),
            ('identities','gc_role_arn','arn:aws:iam::123456789012:role/scap-writer'),
            ('identities','gc_access_key_env','SCAP_R6_WRITER_ACCESS_KEY'),
            ('budget','max_spend_usd','NaN'),
            ('budget','max_s3_requests',True),
            ('budget','max_wall_seconds',660),
            ('slo','minimum_original_ack_per_second',11),
            ('slo','maximum_unknown_parts_per_million',1000001),
            ('slo','lost_original_ack_transactions',1),
            ('slo','p99_ms',0),
        )
        with tempfile.TemporaryDirectory() as temporary:
            directory=Path(temporary);base=complete(directory)
            for section,key,wrong in changes:
                with self.subTest(section=section,key=key):
                    value=copy.deepcopy(base);value[section][key]=wrong
                    with self.assertRaises(ValueError):check.Inputs(directory).check(value)
            value=copy.deepcopy(base);value['target'].update(default_encryption='SSE-KMS',
                kms_key_arn='arn:aws:kms:eu-west-1:123456789012:key/wrong-region')
            with self.assertRaises(ValueError):check.Inputs(directory).check(value)

    def test_artifact_tampering_missing_symlinks_and_escape_are_distinct(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory=Path(temporary);base=complete(directory)
            p=directory/'authorization.txt';p.write_bytes(b'changed')
            with self.assertRaises(ValueError):check.Inputs(directory).check(base)
            p.unlink();result=check.Inputs(directory).check(base)
            self.assertIn('artifacts.authorization.file',result['missing'])
            p.symlink_to(directory/'deployment.txt')
            with self.assertRaises(ValueError):check.Inputs(directory).check(base)
            p.unlink()
            for name in ('../escape','/absolute','a/../file','a//file','a\\file','.'):
                value=copy.deepcopy(base);value['artifacts']['authorization']['path']=name
                with self.subTest(name=name),self.assertRaises(ValueError):check.Inputs(directory).check(value)

    def test_profile_is_strict_bounded_json_and_never_accepts_secret_fields(self):
        for raw in (b'{"x":1,"x":2}',b'{"x":NaN}',b' '* (check.MAX_PROFILE_BYTES+1)):
            with self.assertRaises(ValueError):check.parse(raw)
        value=template();value['identities']['access_key']='DO_NOT_ECHO_SECRET'
        with self.assertRaises(ValueError):check.Inputs('.').check(value)
        value=template();value['schema_version']=True
        with self.assertRaises(ValueError):check.Inputs('.').check(value)

    def test_cli_preserves_nonpass_exit_status_no_secret_echo_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory=Path(temporary);path=directory/'profile.json';out=directory/'report.json'
            path.write_text(json.dumps(template()))
            with redirect_stdout(io.StringIO()) as console:
                self.assertEqual(check.main([str(path),'--output',str(out)]),2)
            self.assertEqual(out.read_text(),console.getvalue())
            before=out.read_bytes()
            with self.assertRaises(FileExistsError):
                check.main([str(path),'--output',str(out)])
            self.assertEqual(out.read_bytes(),before)
            value=template();value['extra']='DO_NOT_ECHO_SECRET';path.write_text(json.dumps(value))
            with redirect_stdout(io.StringIO()) as console:
                self.assertEqual(check.main([str(path)]),1)
            self.assertNotIn('DO_NOT_ECHO_SECRET',console.getvalue())
            self.assertEqual(json.loads(console.getvalue())['status'],'INVALID_INPUTS_NOT_RUN')


if __name__=='__main__':
    unittest.main()
