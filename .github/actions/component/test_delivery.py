import os
import subprocess
import unittest
from unittest.mock import patch

import deliver


class DeliveryTests(unittest.TestCase):
    def test_receipt_for_other_attempt_or_digest_fails(self):
        payload = {'digest': 'a' * 64, 'phase': 'canary', 'try': '2'}
        for change in ({'try': '1'}, {'phase': 'stable'}, {'digest': 'b' * 64}):
            receipt = {'request': {**payload, **change}, 'result': 'success'}
            with patch.object(deliver, 'signed', return_value=receipt), self.assertRaises(SystemExit):
                deliver.await_receipt('url', payload)

    def test_no_receipt_times_out(self):
        with patch.object(deliver, 'signed', return_value=None), patch('time.sleep'), \
             patch('time.monotonic', side_effect=[0, 1, 15]), self.assertRaisesRegex(SystemExit, 'no signed response'):
            deliver.await_receipt('url', {}, timeout=10)

    def test_missing_credentials_fail_before_dispatch(self):
        with patch.dict(os.environ, DISPATCH_TOKEN='', RECEIVER='receiver'), self.assertRaises(SystemExit):
            deliver.dispatch({}, '1.0.0')

    def test_corrupt_signature_is_fatal(self):
        with patch.object(deliver, 'fetch', side_effect=[b'{}', b'AAAA']), \
             self.assertRaises(subprocess.CalledProcessError):
            deliver.signed('url')

    def test_canary_never_moves_latest_and_readback_is_required(self):
        digest = 'sha256:' + 'f' * 64
        repo = 'ghcr.io/kindlingai/model-loader'
        with patch.object(deliver, 'run', return_value=digest):
            images = deliver.image_specs(repo + ':0.3.3 canary latest')
        with patch.object(deliver, 'run', side_effect=[digest, 'changed']), self.assertRaises(SystemExit):
            deliver.verify_images(images, 'prepare')
        with patch.object(deliver, 'run', side_effect=['', 'changed']) as run, self.assertRaises(SystemExit):
            deliver.move_images(images, 'canary')
        self.assertEqual(run.call_args_list[0].args, ('crane', 'tag', repo + '@' + digest, 'canary'))
        self.assertEqual(run.call_args_list[1].args, ('crane', 'digest', repo + ':canary'))


if __name__ == '__main__':
    unittest.main()
