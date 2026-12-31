#!/usr/bin/env python3
#
# Copyright (c) 2014-present MongoDB, Inc.
# Copyright (c) 2008-2014 WiredTiger, Inc.
#    All rights reserved.
#
# See the file LICENSE for redistribution information.

import io
import unittest
from contextlib import redirect_stdout
from unittest.mock import call, patch

import atomic_review


class TestAtomicReview(unittest.TestCase):
    def check_review_request(self, requested=(), reviews=(), request_team=True):
        url = 'https://api.github.com/repos/wiredtiger/wiredtiger/pulls/1'
        pr = {'state': 'open', 'draft': False, 'requested_teams': [],
            'requested_reviewers': [{'login': login, 'type': 'User'} for login in requested]}
        responses = {
            f'{url}/files': [{'filename': 'src/conn/conn_compact.c',
                'patch': '+    __wt_atomic_load_bool_relaxed(&signalled);'}],
            f'{url}/reviews': reviews,
            f'https://api.github.com/orgs/wiredtiger/teams/{atomic_review.TEAM}/members':
                [{'login': 'mana2-bot', 'type': 'User'}, {'login': 'expert', 'type': 'User'}]
        }
        with patch.object(atomic_review, 'api_list', side_effect=responses.__getitem__), \
          patch.object(atomic_review, 'api', side_effect=[(pr, ''),
              ({'requested_teams': [{'slug': atomic_review.TEAM}]}, '')]) as api, \
          redirect_stdout(io.StringIO()):
            atomic_review.run(1)

        expected_calls = [call(url)]
        if request_team:
            expected_calls.append(call(f'{url}/requested_reviewers',
                body={'reviewers': [], 'team_reviewers': [atomic_review.TEAM]}))
        self.assertEqual(api.call_args_list, expected_calls)

    def test_requested_bot_does_not_cover_review(self):
        self.check_review_request(requested=['mana2-bot'])

    def test_bot_reviews_do_not_cover_review(self):
        for state in ('APPROVED', 'CHANGES_REQUESTED', 'COMMENTED', 'PENDING'):
            with self.subTest(state=state):
                self.check_review_request(reviews=[
                    {'user': {'login': 'mana2-bot', 'type': 'User'}, 'state': state}])

    def test_requested_human_covers_review(self):
        self.check_review_request(requested=['expert'], request_team=False)

    def test_human_reviews_cover_review(self):
        for state in ('APPROVED', 'CHANGES_REQUESTED', 'COMMENTED', 'PENDING'):
            with self.subTest(state=state):
                self.check_review_request(reviews=[
                    {'user': {'login': 'expert', 'type': 'User'}, 'state': state}],
                    request_team=False)

    def test_bot_does_not_override_human_coverage(self):
        self.check_review_request(requested=['mana2-bot', 'expert'], request_team=False)

    def test_nonmember_does_not_cover_review(self):
        self.check_review_request(requested=['other-reviewer'])


if __name__ == '__main__':
    unittest.main()
