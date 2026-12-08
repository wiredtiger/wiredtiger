#!/usr/bin/env python3
#
# Copyright (c) 2014-present MongoDB, Inc.
# Copyright (c) 2008-2014 WiredTiger, Inc.
#    All rights reserved.
#
# See the file LICENSE for redistribution information.

import unittest
from unittest.mock import call, patch

import atomic_review


class TestAtomicReview(unittest.TestCase):
    URL = 'https://api.github.com/repos/wiredtiger/wiredtiger/pulls/123'
    MEMBERS = f'https://api.github.com/orgs/wiredtiger/teams/{atomic_review.TEAM}/members'
    FILES = [{'filename': 'src/example.c', 'patch': '+__wt_atomic_add32(value, 1);'}]

    def pr(self):
        return dict(state='open', draft=False, requested_teams=[], requested_reviewers=[])

    def review(self, state, login='expert'):
        return {'state': state, 'user': {'login': login}}

    def run_with_responses(self, responses):
        with patch.object(atomic_review, 'api', side_effect=responses) as api:
            atomic_review.run(123)
        return api

    def test_draft_and_closed_prs(self):
        draft = self.pr()
        draft['draft'] = True
        for pr in [draft, dict(state='closed')]:
            with self.subTest(pr=pr):
                api = self.run_with_responses([(pr, '')])
                api.assert_called_once_with(self.URL)

    def test_completed_or_pending_team_review(self):
        for state in ('APPROVED', 'CHANGES_REQUESTED', 'COMMENTED', 'PENDING'):
            with self.subTest(state=state):
                api = self.run_with_responses([(self.pr(), ''), (self.FILES, ''),
                    ([self.review(state)], ''), ([{'login': 'expert'}], '')])
                self.assertEqual(api.call_args_list, [call(self.URL),
                    call(f'{self.URL}/files?per_page=100'),
                    call(f'{self.URL}/reviews?per_page=100'),
                    call(f'{self.MEMBERS}?per_page=100')])

    def test_absent_or_dismissed_reviews_do_not_suppress_request(self):
        for reviews in ([], [self.review('DISMISSED')]):
            with self.subTest(reviews=reviews):
                api = self.run_with_responses([(self.pr(), ''), (self.FILES, ''),
                    (reviews, ''), ({'requested_teams': [{'slug': atomic_review.TEAM}]}, '')])
                self.assert_request(api)

    def test_nonmember_review_does_not_suppress_request(self):
        api = self.run_with_responses([(self.pr(), ''), (self.FILES, ''),
            ([self.review('APPROVED', 'other')], ''), ([{'login': 'expert'}], ''),
            ({'requested_teams': [{'slug': atomic_review.TEAM}]}, '')])
        self.assert_request(api)

    def test_individual_team_request_suppresses_group_request(self):
        pr = self.pr()
        pr['requested_reviewers'] = [{'login': 'expert'}]
        api = self.run_with_responses([(pr, ''), (self.FILES, ''),
            ([], ''), ([{'login': 'expert'}], '')])
        self.assertEqual(api.call_count, 4)
        self.assertEqual(api.call_args, call(f'{self.MEMBERS}?per_page=100'))

    def test_individual_nonmember_request_does_not_suppress_group_request(self):
        pr = self.pr()
        pr['requested_reviewers'] = [{'login': 'other'}]
        api = self.run_with_responses([(pr, ''), (self.FILES, ''),
            ([], ''), ([{'login': 'expert'}], ''),
            ({'requested_teams': [{'slug': atomic_review.TEAM}]}, '')])
        self.assert_request(api)

    def test_no_atomic_changes_or_existing_request(self):
        for files, teams in (([], []), (self.FILES, [{'slug': atomic_review.TEAM}])):
            with self.subTest(files=files, teams=teams):
                pr = self.pr()
                pr['requested_teams'] = teams
                api = self.run_with_responses([(pr, ''), (files, '')])
                self.assertEqual(api.call_count, 2)

    def test_paginated_files_reviews_and_members(self):
        files_next = f'{self.URL}/files?per_page=100&page=2'
        reviews_next = f'{self.URL}/reviews?per_page=100&page=2'
        members_next = f'{self.MEMBERS}?per_page=100&page=2'
        api = self.run_with_responses([(self.pr(), ''),
            ([], f'<{files_next}>; rel="next"'), (self.FILES, ''),
            ([self.review('PENDING')], f'<{reviews_next}>; rel="next"'),
            ([self.review('APPROVED')], ''),
            ([{'login': 'other'}], f'<{members_next}>; rel="next"'),
            ([{'login': 'expert'}], '')])
        self.assertEqual(api.call_count, 7)
        for url in (files_next, reviews_next, members_next):
            self.assertIn(call(url), api.call_args_list)

    def test_membership_error_does_not_request_review(self):
        with patch.object(atomic_review, 'api', side_effect=[(self.pr(), ''),
            (self.FILES, ''), ([self.review('APPROVED')], ''),
            RuntimeError('Cannot read team members')]) as api:
            with self.assertRaisesRegex(RuntimeError, 'Cannot read team members'):
                atomic_review.run(123)
        self.assertEqual(api.call_count, 4)

    def assert_request(self, api):
        self.assertEqual(api.call_args, call(f'{self.URL}/requested_reviewers',
            body={'reviewers': [], 'team_reviewers': [atomic_review.TEAM]}))


if __name__ == '__main__':
    unittest.main()
