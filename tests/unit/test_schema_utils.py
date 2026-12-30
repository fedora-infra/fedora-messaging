# SPDX-FileCopyrightText: 2024 Red Hat, Inc
#
# SPDX-License-Identifier: GPL-2.0-or-later

from urllib import parse

import pytest

from fedora_messaging import schema_utils


class TestAvatarURL:
    def test_base(self):
        expected = (
            "https://seccdn.libravatar.org/avatar/"
            "7cebe82e9588dcccabc7f32d50901befeb4dfa42baf08044791feea4b48b2e34"
            "?s=64&d=retro"
        )
        assert schema_utils.user_avatar_url("testuser") == expected

    def test_size(self):
        # Check default size == 64
        default_url = parse.urlparse(schema_utils.user_avatar_url("testuser"))
        assert ("s", "64") in parse.parse_qsl(default_url.query)
        # Check a different size
        custom_url = parse.urlparse(schema_utils.user_avatar_url("testuser", size=128))
        assert ("s", "128") in parse.parse_qsl(custom_url.query)

    def test_different_default(self):
        url = schema_utils.user_avatar_url("testuser", default="testdefault")
        assert ("d", "testdefault") in parse.parse_qsl(parse.urlparse(url).query)


class TestLibravatarURL:
    def test_openid(self):
        expected = (
            "https://seccdn.libravatar.org/avatar/"
            "ae5deb822e0d71992900471a7199d0d95b8e7c9d05c40a8245a281fd2c1d6684"
            "?s=64&d=retro"
        )
        assert schema_utils.libravatar_url(openid="testuser") == expected

    def test_email(self):
        expected = (
            "https://seccdn.libravatar.org/avatar/"
            "ae5deb822e0d71992900471a7199d0d95b8e7c9d05c40a8245a281fd2c1d6684"
            "?s=64&d=retro"
        )
        assert schema_utils.libravatar_url(email="testuser") == expected

    def test_invalid_params(self):
        with pytest.raises(ValueError):
            schema_utils.libravatar_url()


class TestLibravatarEmailNormalisation:
    def test_mixed_case_email_matches_the_lowercase_hash(self):
        # The Libravatar API defines the hash over the lowercased address, so
        # George@example.com and george@example.com are the same avatar.
        expected = (
            "https://seccdn.libravatar.org/avatar/"
            "a744863d83aefc35f62f9a247025dedfc8964b3c0b39dd794dd3816851fc4a94"
            "?s=64&d=retro"
        )
        assert schema_utils.libravatar_url(email="TestUser@Example.COM") == expected
        assert schema_utils.libravatar_url(email="testuser@example.com") == expected

    def test_surrounding_whitespace_is_ignored(self):
        expected = (
            "https://seccdn.libravatar.org/avatar/"
            "a744863d83aefc35f62f9a247025dedfc8964b3c0b39dd794dd3816851fc4a94"
            "?s=64&d=retro"
        )
        assert schema_utils.libravatar_url(email=" testuser@example.com ") == expected

    def test_openid_is_not_lowercased(self):
        upper = schema_utils.libravatar_url(openid="http://Example.org/user")
        lower = schema_utils.libravatar_url(openid="http://example.org/user")
        assert upper != lower
