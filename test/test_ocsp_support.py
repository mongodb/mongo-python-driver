# Copyright 2026-present MongoDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests for pymongo.ocsp_support."""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock, Mock, patch

import pytest

sys.path[0:0] = [""]

import pymongo
from pymongo.errors import ServerSelectionTimeoutError
from test import unittest

pytestmark = pytest.mark.ocsp

if TYPE_CHECKING:
    from OpenSSL.SSL import Connection

CA_FILE = os.environ.get("CA_FILE")
OCSP_TLS_SHOULD_SUCCEED = os.environ.get("OCSP_TLS_SHOULD_SUCCEED") == "true"

FORMAT = "%(asctime)s %(levelname)s %(module)s %(message)s"
logging.basicConfig(format=FORMAT, level=logging.DEBUG)


def _connect(options):
    assert CA_FILE is not None
    uri = f"mongodb://localhost:27017/?serverSelectionTimeoutMS=10000&tlsCAFile={Path(CA_FILE).as_posix()}&{options}"
    print(uri)
    try:
        client = pymongo.MongoClient(uri)
        client.admin.command("ping")
    finally:
        client.close()


class TestOCSP(unittest.TestCase):
    def test_tls_insecure(self):
        # Should always succeed
        options = "tls=true&tlsInsecure=true"
        _connect(options)

    def test_allow_invalid_certificates(self):
        # Should always succeed
        options = "tls=true&tlsAllowInvalidCertificates=true"
        _connect(options)

    def test_tls(self):
        options = "tls=true"
        if not OCSP_TLS_SHOULD_SUCCEED:
            self.assertRaisesRegex(
                ServerSelectionTimeoutError, "invalid status response", _connect, options
            )
        else:
            _connect(options)


pytest.importorskip("cryptography")
pytest.importorskip("requests")

from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.asymmetric.dsa import DSAPublicKey
from cryptography.hazmat.primitives.asymmetric.ec import EllipticCurvePublicKey
from cryptography.hazmat.primitives.asymmetric.mlkem import (
    MLKEM768PublicKey,
    MLKEM1024PublicKey,
)
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPublicKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from cryptography.x509 import (
    AuthorityInformationAccess,
    BasicConstraints,
    ExtensionNotFound,
    Name,
    NameAttribute,
    NameOID,
    TLSFeature,
    TLSFeatureType,
    ocsp,
)
from cryptography.x509.ocsp import (
    OCSPCertStatus,
    OCSPRequestBuilder,
    OCSPResponseBuilder,
    OCSPResponseStatus,
)
from cryptography.x509.oid import AuthorityInformationAccessOID, ExtendedKeyUsageOID

from pymongo.ocsp_cache import _OCSPCache
from pymongo.ocsp_support import (
    _get_certs_by_key_hash,
    _get_certs_by_name,
    _get_extension,
    _get_issuer_cert,
    _get_ocsp_response,
    _ocsp_callback,
    _public_key_hash,
    _verify_response,
    _verify_response_signature,
    _verify_signature,
)


class TestGetIssuerCert(unittest.TestCase):
    def test_found_in_chain(self):
        issuer_name = Mock()
        cert = Mock()
        cert.issuer = issuer_name
        candidate = Mock()
        candidate.subject = issuer_name

        self.assertEqual(_get_issuer_cert(cert, [candidate], None), candidate)

    def test_found_in_trusted_ca(self):
        issuer_name = Mock()
        cert = Mock()
        cert.issuer = issuer_name
        wrong = Mock()
        wrong.subject = Mock()
        trusted = Mock()
        trusted.subject = issuer_name

        self.assertEqual(_get_issuer_cert(cert, [wrong], [trusted]), trusted)

    def test_not_found_no_trusted(self):
        cert = Mock()
        cert.issuer = Mock()
        other = Mock()
        other.subject = Mock()

        self.assertIsNone(_get_issuer_cert(cert, [other], None))

    def test_not_found_with_trusted(self):
        cert = Mock()
        cert.issuer = Mock()
        other = Mock()
        other.subject = Mock()

        self.assertIsNone(_get_issuer_cert(cert, [other], [other]))


class TestVerifySignature(unittest.TestCase):
    def test_rsa_valid(self):
        key = MagicMock(spec=RSAPublicKey)
        self.assertEqual(_verify_signature(key, b"sig", Mock(), b"data"), 1)  # type: ignore[arg-type]
        key.verify.assert_called_once()

    def test_rsa_invalid(self):
        key = MagicMock(spec=RSAPublicKey)
        key.verify.side_effect = InvalidSignature()
        self.assertEqual(_verify_signature(key, b"sig", Mock(), b"data"), 0)  # type: ignore[arg-type]

    def test_dsa_valid(self):
        key = MagicMock(spec=DSAPublicKey)
        self.assertEqual(_verify_signature(key, b"sig", Mock(), b"data"), 1)  # type: ignore[arg-type]
        key.verify.assert_called_once()

    def test_ec_valid(self):
        key = MagicMock(spec=EllipticCurvePublicKey)
        self.assertEqual(_verify_signature(key, b"sig", Mock(), b"data"), 1)  # type: ignore[arg-type]
        key.verify.assert_called_once()

    def test_x25519_skips_verify(self):
        class FakeX25519:
            verify = MagicMock()

        with patch("pymongo.ocsp_support._X25519PublicKey", FakeX25519):
            key = FakeX25519()
            self.assertEqual(_verify_signature(key, b"sig", Mock(), b"data"), 1)  # type: ignore[arg-type]
            key.verify.assert_not_called()

    def test_x448_skips_verify(self):
        class FakeX448:
            verify = MagicMock()

        with patch("pymongo.ocsp_support._X448PublicKey", FakeX448):
            key = FakeX448()
            self.assertEqual(_verify_signature(key, b"sig", Mock(), b"data"), 1)  # type: ignore[arg-type]
            key.verify.assert_not_called()

    def test_mlkem768_fails_closed(self):
        # ML-KEM is a key encapsulation mechanism, so an ML-KEM public key has
        # no verify(). Certificate.public_key() can return one, which used to
        # reach the generic branch and raise AttributeError. A spec'd mock has
        # no verify() either, so reaching that branch again would raise here too.
        key = MagicMock(spec=MLKEM768PublicKey)
        self.assertEqual(_verify_signature(key, b"sig", Mock(), b"data"), 0)  # type: ignore[arg-type]

    def test_mlkem1024_fails_closed(self):
        key = MagicMock(spec=MLKEM1024PublicKey)
        self.assertEqual(_verify_signature(key, b"sig", Mock(), b"data"), 0)  # type: ignore[arg-type]

    def test_other_key_valid(self):
        key = Mock()
        self.assertEqual(_verify_signature(key, b"sig", Mock(), b"data"), 1)  # type: ignore[arg-type]
        key.verify.assert_called_once()


class TestGetExtension(unittest.TestCase):
    def test_found(self):
        ext = Mock()
        cert = Mock()
        cert.extensions.get_extension_for_class.return_value = ext
        self.assertEqual(_get_extension(cert, TLSFeature), ext)

    def test_not_found(self):
        cert = Mock()
        cert.extensions.get_extension_for_class.side_effect = ExtensionNotFound("missing", Mock())
        self.assertIsNone(_get_extension(cert, TLSFeature))


class TestPublicKeyHash(unittest.TestCase):
    def test_rsa(self):
        key = MagicMock(spec=RSAPublicKey)
        key.public_bytes.return_value = b"rsa_key_bytes"
        cert = Mock()
        cert.public_key.return_value = key
        result = _public_key_hash(cert)
        self.assertEqual(len(result), 20)
        key.public_bytes.assert_called_once_with(Encoding.DER, PublicFormat.PKCS1)

    def test_ec(self):
        key = MagicMock(spec=EllipticCurvePublicKey)
        key.public_bytes.return_value = b"ec_key_bytes"
        cert = Mock()
        cert.public_key.return_value = key
        result = _public_key_hash(cert)
        self.assertEqual(len(result), 20)
        key.public_bytes.assert_called_once_with(Encoding.X962, PublicFormat.UncompressedPoint)

    def test_other_key_type(self):
        key = Mock()
        key.public_bytes.return_value = b"other_key_bytes"
        cert = Mock()
        cert.public_key.return_value = key
        result = _public_key_hash(cert)
        self.assertEqual(len(result), 20)
        key.public_bytes.assert_called_once_with(Encoding.DER, PublicFormat.SubjectPublicKeyInfo)


class TestGetCerts(unittest.TestCase):
    @patch("pymongo.ocsp_support._public_key_hash")
    def test_by_key_hash_match(self, mock_hash):
        issuer = Mock()
        issuer.subject = "issuer_subject"
        cert1 = Mock()
        cert1.issuer = "issuer_subject"
        cert2 = Mock()
        cert2.issuer = "other_subject"
        mock_hash.side_effect = lambda c: b"hash1" if c is cert1 else b"hash2"

        result = _get_certs_by_key_hash([cert1, cert2], issuer, b"hash1")
        self.assertEqual(result, [cert1])

    @patch("pymongo.ocsp_support._public_key_hash")
    def test_by_key_hash_no_match(self, mock_hash):
        issuer = Mock()
        issuer.subject = "issuer_subject"
        cert = Mock()
        cert.issuer = "issuer_subject"
        mock_hash.return_value = b"other_hash"

        result = _get_certs_by_key_hash([cert], issuer, b"expected_hash")
        self.assertEqual(result, [])

    def test_by_name_match(self):
        issuer = Mock()
        issuer.subject = "issuer"
        cert1 = Mock()
        cert1.subject = "responder"
        cert1.issuer = "issuer"
        cert2 = Mock()
        cert2.subject = "other"
        cert2.issuer = "issuer"

        result = _get_certs_by_name([cert1, cert2], issuer, cast("Name", "responder"))
        self.assertEqual(result, [cert1])

    def test_by_name_no_match(self):
        issuer = Mock()
        issuer.subject = "issuer"
        cert = Mock()
        cert.subject = "other"
        cert.issuer = "issuer"

        result = _get_certs_by_name([cert], issuer, cast("Name", "responder"))
        self.assertEqual(result, [])


class TestVerifyResponseSignature(unittest.TestCase):
    @patch("pymongo.ocsp_support._verify_signature")
    def test_responder_is_issuer_by_name(self, mock_verify_sig):
        mock_verify_sig.return_value = 1
        name = Mock()
        issuer = Mock()
        issuer.subject = name
        response = Mock()
        response.responder_name = name
        response.responder_key_hash = b"rkey"
        response.issuer_key_hash = b"ikey"

        self.assertEqual(_verify_response_signature(issuer, response), 1)

    @patch("pymongo.ocsp_support._verify_signature")
    def test_responder_is_issuer_by_key_hash(self, mock_verify_sig):
        mock_verify_sig.return_value = 1
        issuer = Mock()
        response = Mock()
        response.responder_name = None
        response.responder_key_hash = b"same"
        response.issuer_key_hash = b"same"

        self.assertEqual(_verify_response_signature(issuer, response), 1)

    @patch("pymongo.ocsp_support._verify_signature")
    @patch("pymongo.ocsp_support._get_extension")
    @patch("pymongo.ocsp_support._get_certs_by_name")
    def test_delegate_by_name_success(self, mock_by_name, mock_get_ext, mock_verify_sig):
        mock_verify_sig.return_value = 1
        mock_by_name.return_value = [Mock()]
        ext = Mock()
        ext.value = [ExtendedKeyUsageOID.OCSP_SIGNING]
        mock_get_ext.return_value = ext
        name = Mock()
        issuer = Mock()
        issuer.subject = Mock()
        response = Mock()
        response.responder_name = name
        response.responder_key_hash = b"rkey"
        response.issuer_key_hash = b"ikey"
        response.certificates = []

        self.assertEqual(_verify_response_signature(issuer, response), 1)

    @patch("pymongo.ocsp_support._get_certs_by_key_hash")
    def test_delegate_by_key_hash_no_certs(self, mock_by_hash):
        mock_by_hash.return_value = []
        issuer = Mock()
        response = Mock()
        response.responder_name = None
        response.responder_key_hash = b"rkey"
        response.issuer_key_hash = b"ikey"
        response.certificates = []

        self.assertEqual(_verify_response_signature(issuer, response), 0)

    @patch("pymongo.ocsp_support._get_extension")
    @patch("pymongo.ocsp_support._get_certs_by_name")
    def test_delegate_no_eku_extension(self, mock_by_name, mock_get_ext):
        mock_by_name.return_value = [Mock()]
        mock_get_ext.return_value = None
        name = Mock()
        issuer = Mock()
        issuer.subject = Mock()
        response = Mock()
        response.responder_name = name
        response.responder_key_hash = b"rkey"
        response.issuer_key_hash = b"ikey"
        response.certificates = []

        self.assertEqual(_verify_response_signature(issuer, response), 0)

    @patch("pymongo.ocsp_support._get_extension")
    @patch("pymongo.ocsp_support._get_certs_by_name")
    def test_delegate_ocsp_signing_missing(self, mock_by_name, mock_get_ext):
        mock_by_name.return_value = [Mock()]
        ext = Mock()
        ext.value = []  # OCSP_SIGNING not present
        mock_get_ext.return_value = ext
        name = Mock()
        issuer = Mock()
        issuer.subject = Mock()
        response = Mock()
        response.responder_name = name
        response.responder_key_hash = b"rkey"
        response.issuer_key_hash = b"ikey"
        response.certificates = []

        self.assertEqual(_verify_response_signature(issuer, response), 0)

    @patch("pymongo.ocsp_support._verify_signature")
    @patch("pymongo.ocsp_support._get_extension")
    @patch("pymongo.ocsp_support._get_certs_by_name")
    def test_delegate_cert_sig_fail(self, mock_by_name, mock_get_ext, mock_verify_sig):
        mock_verify_sig.return_value = 0
        mock_by_name.return_value = [Mock()]
        ext = Mock()
        ext.value = [ExtendedKeyUsageOID.OCSP_SIGNING]
        mock_get_ext.return_value = ext
        name = Mock()
        issuer = Mock()
        issuer.subject = Mock()
        response = Mock()
        response.responder_name = name
        response.responder_key_hash = b"rkey"
        response.issuer_key_hash = b"ikey"
        response.certificates = []

        self.assertEqual(_verify_response_signature(issuer, response), 0)

    @patch("pymongo.ocsp_support._verify_signature")
    @patch("pymongo.ocsp_support._get_extension")
    @patch("pymongo.ocsp_support._get_certs_by_key_hash")
    def test_delegate_by_key_hash_success(self, mock_by_hash, mock_get_ext, mock_verify_sig):
        mock_verify_sig.return_value = 1
        mock_by_hash.return_value = [Mock()]
        ext = Mock()
        ext.value = [ExtendedKeyUsageOID.OCSP_SIGNING]
        mock_get_ext.return_value = ext
        issuer = Mock()
        issuer.subject = Mock()
        response = Mock()
        response.responder_name = None
        response.responder_key_hash = b"rkey"
        response.issuer_key_hash = b"ikey"
        response.certificates = []

        self.assertEqual(_verify_response_signature(issuer, response), 1)


class TestVerifyResponse(unittest.TestCase):
    @patch("pymongo.ocsp_support._verify_response_signature", return_value=0)
    def test_sig_fail(self, _):
        self.assertEqual(_verify_response(Mock(), Mock()), 0)

    @patch("pymongo.ocsp_support._verify_response_signature", return_value=1)
    @patch("pymongo.ocsp_support._next_update")
    @patch("pymongo.ocsp_support._this_update")
    def test_valid(self, mock_this, mock_next, _):
        now = datetime.now(tz=timezone.utc)
        mock_this.return_value = now - timedelta(seconds=60)
        mock_next.return_value = now + timedelta(hours=1)
        self.assertEqual(_verify_response(Mock(), Mock()), 1)

    @patch("pymongo.ocsp_support._verify_response_signature", return_value=1)
    @patch("pymongo.ocsp_support._next_update")
    @patch("pymongo.ocsp_support._this_update")
    def test_this_update_in_future(self, mock_this, mock_next, _):
        now = datetime.now(tz=timezone.utc)
        mock_this.return_value = now + timedelta(seconds=60)
        mock_next.return_value = now + timedelta(hours=1)
        self.assertEqual(_verify_response(Mock(), Mock()), 0)

    @patch("pymongo.ocsp_support._verify_response_signature", return_value=1)
    @patch("pymongo.ocsp_support._next_update")
    @patch("pymongo.ocsp_support._this_update")
    def test_next_update_in_past(self, mock_this, mock_next, _):
        now = datetime.now(tz=timezone.utc)
        mock_this.return_value = now - timedelta(hours=2)
        mock_next.return_value = now - timedelta(seconds=60)
        self.assertEqual(_verify_response(Mock(), Mock()), 0)

    @patch("pymongo.ocsp_support._verify_response_signature", return_value=1)
    @patch("pymongo.ocsp_support._next_update")
    @patch("pymongo.ocsp_support._this_update")
    def test_naive_datetime(self, mock_this, mock_next, _):
        # Exercises the code path where _verify_response strips tzinfo from `now`
        # to match naive timestamps returned by cryptography (tzinfo=None).
        now = datetime.now(tz=timezone.utc).replace(tzinfo=None)
        mock_this.return_value = now - timedelta(seconds=60)
        mock_next.return_value = now + timedelta(hours=1)
        self.assertEqual(_verify_response(Mock(), Mock()), 1)

    @patch("pymongo.ocsp_support._verify_response_signature", return_value=1)
    @patch("pymongo.ocsp_support._next_update")
    @patch("pymongo.ocsp_support._this_update")
    def test_none_timestamps(self, mock_this, mock_next, _):
        mock_this.return_value = None
        mock_next.return_value = None
        self.assertEqual(_verify_response(Mock(), Mock()), 1)


class TestGetOcspResponse(unittest.TestCase):
    @patch("pymongo.ocsp_support._build_ocsp_request")
    def test_cached(self, mock_build):
        mock_request = Mock()
        mock_build.return_value = mock_request
        mock_response = Mock()
        cache = MagicMock()
        cache.__getitem__.return_value = mock_response

        result = _get_ocsp_response(Mock(), Mock(), "http://ocsp.example.com", cache)
        self.assertEqual(result, mock_response)
        cache.__setitem__.assert_not_called()

    @patch("pymongo._csot.clamp_remaining", return_value=5.0)
    @patch("pymongo.ocsp_support._post")
    @patch("pymongo.ocsp_support._build_ocsp_request")
    def test_http_exception(self, mock_build, mock_post, _):
        from requests.exceptions import RequestException

        mock_build.return_value = Mock()
        cache = MagicMock()
        cache.__getitem__.side_effect = KeyError()
        mock_post.side_effect = RequestException("connection failed")

        result = _get_ocsp_response(Mock(), Mock(), "http://ocsp.example.com", cache)
        self.assertIsNone(result)

    @patch("pymongo._csot.clamp_remaining", return_value=5.0)
    @patch("pymongo.ocsp_support._post")
    @patch("pymongo.ocsp_support._build_ocsp_request")
    def test_non_200_response(self, mock_build, mock_post, _):
        mock_build.return_value = Mock()
        cache = MagicMock()
        cache.__getitem__.side_effect = KeyError()
        http_resp = Mock()
        http_resp.status_code = 503
        mock_post.return_value = http_resp

        result = _get_ocsp_response(Mock(), Mock(), "http://ocsp.example.com", cache)
        self.assertIsNone(result)

    @patch("pymongo._csot.clamp_remaining", return_value=5.0)
    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._post")
    @patch("pymongo.ocsp_support._build_ocsp_request")
    def test_unsuccessful_ocsp_status(self, mock_build, mock_post, mock_load, _):
        mock_build.return_value = Mock()
        cache = MagicMock()
        cache.__getitem__.side_effect = KeyError()
        http_resp = Mock()
        http_resp.status_code = 200
        http_resp.content = b"ocsp_bytes"
        mock_post.return_value = http_resp
        ocsp_resp = Mock()
        ocsp_resp.response_status = OCSPResponseStatus.UNAUTHORIZED
        mock_load.return_value = ocsp_resp

        result = _get_ocsp_response(Mock(), Mock(), "http://ocsp.example.com", cache)
        self.assertIsNone(result)

    @patch("pymongo._csot.clamp_remaining", return_value=5.0)
    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._post")
    @patch("pymongo.ocsp_support._build_ocsp_request")
    def test_serial_number_mismatch(self, mock_build, mock_post, mock_load, _):
        mock_request = Mock()
        mock_request.serial_number = 12345
        mock_build.return_value = mock_request
        cache = MagicMock()
        cache.__getitem__.side_effect = KeyError()
        http_resp = Mock()
        http_resp.status_code = 200
        http_resp.content = b"ocsp_bytes"
        mock_post.return_value = http_resp
        ocsp_resp = Mock()
        ocsp_resp.response_status = OCSPResponseStatus.SUCCESSFUL
        ocsp_resp.serial_number = 99999
        mock_load.return_value = ocsp_resp

        result = _get_ocsp_response(Mock(), Mock(), "http://ocsp.example.com", cache)
        self.assertIsNone(result)

    @patch("pymongo._csot.clamp_remaining", return_value=5.0)
    @patch("pymongo.ocsp_support._verify_response", return_value=0)
    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._post")
    @patch("pymongo.ocsp_support._build_ocsp_request")
    def test_verify_response_fail(self, mock_build, mock_post, mock_load, mock_verify, _):
        mock_request = Mock()
        mock_request.serial_number = 12345
        mock_build.return_value = mock_request
        cache = MagicMock()
        cache.__getitem__.side_effect = KeyError()
        http_resp = Mock()
        http_resp.status_code = 200
        http_resp.content = b"ocsp_bytes"
        mock_post.return_value = http_resp
        ocsp_resp = Mock()
        ocsp_resp.response_status = OCSPResponseStatus.SUCCESSFUL
        ocsp_resp.serial_number = 12345
        mock_load.return_value = ocsp_resp

        result = _get_ocsp_response(Mock(), Mock(), "http://ocsp.example.com", cache)
        self.assertIsNone(result)

    @patch("pymongo._csot.clamp_remaining", return_value=5.0)
    @patch("pymongo.ocsp_support._verify_response", return_value=1)
    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._post")
    @patch("pymongo.ocsp_support._build_ocsp_request")
    def test_success_caches_response(self, mock_build, mock_post, mock_load, mock_verify, _):
        mock_request = Mock()
        mock_request.serial_number = 12345
        mock_build.return_value = mock_request
        cache = MagicMock()
        cache.__getitem__.side_effect = KeyError()
        http_resp = Mock()
        http_resp.status_code = 200
        http_resp.content = b"ocsp_bytes"
        mock_post.return_value = http_resp
        ocsp_resp = Mock()
        ocsp_resp.response_status = OCSPResponseStatus.SUCCESSFUL
        ocsp_resp.serial_number = 12345
        mock_load.return_value = ocsp_resp

        result = _get_ocsp_response(Mock(), Mock(), "http://ocsp.example.com", cache)
        self.assertEqual(result, ocsp_resp)
        cache.__setitem__.assert_called_once_with(mock_request, ocsp_resp)

    @patch("pymongo._csot.clamp_remaining", return_value=5.0)
    @patch("pymongo.ocsp_support._post")
    @patch("pymongo.ocsp_support._build_ocsp_request")
    def test_malformed_response(self, mock_build, mock_post, _):
        mock_build.return_value = Mock()
        cache = MagicMock()
        cache.__getitem__.side_effect = KeyError()
        http_resp = Mock()
        http_resp.status_code = 200
        http_resp.content = b"malformed"
        mock_post.return_value = http_resp

        result = _get_ocsp_response(Mock(), Mock(), "http://ocsp.example.com", cache)
        self.assertIsNone(result)
        cache.__setitem__.assert_not_called()


class TestOcspCallback(unittest.TestCase):
    def _setup_conn(self, chain_length=1):
        conn = MagicMock()
        pychain = [Mock() for _ in range(chain_length)]
        for item in pychain:
            item.to_cryptography.return_value = Mock()
        conn.get_verified_chain.return_value = pychain
        pycert = Mock()
        pycert.to_cryptography.return_value = Mock()
        conn.get_peer_certificate.return_value = pycert
        return conn

    def _setup_user_data(self, check_ocsp_endpoint=True, cache=None):
        user_data = Mock()
        user_data.check_ocsp_endpoint = check_ocsp_endpoint
        user_data.ocsp_response_cache = cache if cache is not None else Mock()
        return user_data

    def _aia_side_effect(self, uri="http://ocsp.example.com"):
        aia_ext = Mock()
        desc = Mock()
        desc.access_method = AuthorityInformationAccessOID.OCSP
        desc.access_location.value = uri
        aia_ext.value = [desc]

        def side_effect(cert, klass):
            if klass is AuthorityInformationAccess:
                return aia_ext
            return None

        return side_effect

    def test_no_peer_certificate(self):
        conn = MagicMock()
        conn.get_peer_certificate.return_value = None
        self.assertFalse(_ocsp_callback(conn, b"", self._setup_user_data()))

    def test_no_peer_chain(self):
        conn = MagicMock()
        pycert = Mock()
        pycert.to_cryptography.return_value = Mock()
        conn.get_peer_certificate.return_value = pycert
        conn.get_verified_chain.return_value = []
        self.assertFalse(_ocsp_callback(conn, b"", self._setup_user_data()))

    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension")
    def test_no_staple_must_staple_hard_fail(self, mock_get_ext, mock_issuer):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()

        def ext_side_effect(cert, klass):
            if klass is TLSFeature:
                ext = Mock()
                ext.value = [TLSFeatureType.status_request]
                return ext
            return None

        mock_get_ext.side_effect = ext_side_effect
        self.assertFalse(_ocsp_callback(conn, b"", self._setup_user_data()))

    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension", return_value=None)
    def test_no_staple_endpoint_check_disabled(self, _, mock_issuer):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        result = _ocsp_callback(conn, b"", self._setup_user_data(check_ocsp_endpoint=False))
        self.assertTrue(result)

    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension", return_value=None)
    def test_no_staple_no_aia_soft_fail(self, _, mock_issuer):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        self.assertTrue(_ocsp_callback(conn, b"", self._setup_user_data()))

    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension")
    def test_no_staple_aia_no_ocsp_uris_soft_fail(self, mock_get_ext, mock_issuer):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()

        def ext_side_effect(cert, klass):
            if klass is AuthorityInformationAccess:
                aia_ext = Mock()
                desc = Mock()
                desc.access_method = AuthorityInformationAccessOID.CA_ISSUERS  # Not OCSP
                aia_ext.value = [desc]
                return aia_ext
            return None

        mock_get_ext.side_effect = ext_side_effect
        self.assertTrue(_ocsp_callback(conn, b"", self._setup_user_data()))

    @patch("pymongo.ocsp_support._get_issuer_cert", return_value=None)
    @patch("pymongo.ocsp_support._get_extension")
    def test_no_staple_no_issuer_hard_fail(self, mock_get_ext, _):
        conn = self._setup_conn()
        mock_get_ext.side_effect = self._aia_side_effect()
        self.assertFalse(_ocsp_callback(conn, b"", self._setup_user_data()))

    @patch("pymongo.ocsp_support._get_ocsp_response", return_value=None)
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension")
    def test_no_staple_response_none_soft_fail(self, mock_get_ext, mock_issuer, _):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        mock_get_ext.side_effect = self._aia_side_effect()
        self.assertTrue(_ocsp_callback(conn, b"", self._setup_user_data()))

    @patch("pymongo.ocsp_support._get_ocsp_response")
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension")
    def test_no_staple_cert_good(self, mock_get_ext, mock_issuer, mock_get_ocsp):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        mock_get_ext.side_effect = self._aia_side_effect()
        ocsp_resp = Mock()
        ocsp_resp.certificate_status = OCSPCertStatus.GOOD
        mock_get_ocsp.return_value = ocsp_resp
        self.assertTrue(_ocsp_callback(conn, b"", self._setup_user_data()))

    @patch("pymongo.ocsp_support._get_ocsp_response")
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension")
    def test_no_staple_cert_revoked(self, mock_get_ext, mock_issuer, mock_get_ocsp):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        mock_get_ext.side_effect = self._aia_side_effect()
        ocsp_resp = Mock()
        ocsp_resp.certificate_status = OCSPCertStatus.REVOKED
        mock_get_ocsp.return_value = ocsp_resp
        self.assertFalse(_ocsp_callback(conn, b"", self._setup_user_data()))

    @patch("pymongo.ocsp_support._get_ocsp_response")
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension")
    def test_no_staple_unknown_status_soft_fail(self, mock_get_ext, mock_issuer, mock_get_ocsp):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        mock_get_ext.side_effect = self._aia_side_effect()
        ocsp_resp = Mock()
        ocsp_resp.certificate_status = OCSPCertStatus.UNKNOWN
        mock_get_ocsp.return_value = ocsp_resp
        self.assertTrue(_ocsp_callback(conn, b"", self._setup_user_data()))

    @patch("pymongo.ocsp_support._get_ocsp_response", side_effect=RuntimeError("unexpected"))
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension")
    def test_unexpected_error_hard_fail(self, mock_get_ext, mock_issuer, _):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        mock_get_ext.side_effect = self._aia_side_effect()
        with self.assertLogs("pymongo.ocsp_support", level="WARNING") as cm:
            self.assertFalse(_ocsp_callback(conn, b"", self._setup_user_data()))
        self.assertEqual(len(cm.records), 1)
        self.assertIsNotNone(cm.records[0].exc_info)

    @patch("pymongo.ocsp_support._get_ocsp_response", return_value=None)
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension")
    def test_stapled_malformed_soft_fail(self, mock_get_ext, mock_issuer, mock_get_ocsp):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        mock_get_ext.side_effect = self._aia_side_effect()
        self.assertTrue(_ocsp_callback(conn, b"malformed", self._setup_user_data()))
        mock_get_ocsp.assert_called_once()

    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension")
    def test_stapled_malformed_must_staple_hard_fail(self, mock_get_ext, mock_issuer):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()

        def ext_side_effect(cert, klass):
            if klass is TLSFeature:
                ext = Mock()
                ext.value = [TLSFeatureType.status_request]
                return ext
            return None

        mock_get_ext.side_effect = ext_side_effect
        self.assertFalse(_ocsp_callback(conn, b"malformed", self._setup_user_data()))

    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._get_issuer_cert", return_value=None)
    @patch("pymongo.ocsp_support._get_extension", return_value=None)
    def test_stapled_no_issuer(self, _, __, mock_load):
        conn = self._setup_conn()
        mock_load.return_value = Mock()
        self.assertFalse(_ocsp_callback(conn, b"stapled", self._setup_user_data()))

    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension", return_value=None)
    def test_stapled_unsuccessful_status(self, _, mock_issuer, mock_load):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        ocsp_resp = Mock()
        ocsp_resp.response_status = OCSPResponseStatus.UNAUTHORIZED
        mock_load.return_value = ocsp_resp
        self.assertFalse(_ocsp_callback(conn, b"stapled", self._setup_user_data()))

    @patch("pymongo.ocsp_support._verify_response", return_value=0)
    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension", return_value=None)
    def test_stapled_verify_fail(self, _mock_get_ext, mock_issuer, mock_load, _mock_verify_resp):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        ocsp_resp = Mock()
        ocsp_resp.response_status = OCSPResponseStatus.SUCCESSFUL
        mock_load.return_value = ocsp_resp
        self.assertFalse(_ocsp_callback(conn, b"stapled", self._setup_user_data()))

    @patch("pymongo.ocsp_support._build_ocsp_request")
    @patch("pymongo.ocsp_support._verify_response", return_value=1)
    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension", return_value=None)
    def test_stapled_revoked(
        self, _mock_get_ext, mock_issuer, mock_load, _mock_verify_resp, mock_build
    ):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        mock_build.return_value = Mock()
        ocsp_resp = Mock()
        ocsp_resp.response_status = OCSPResponseStatus.SUCCESSFUL
        # Must appear to cover the peer certificate.
        ocsp_resp.serial_number = mock_build.return_value.serial_number
        ocsp_resp.issuer_name_hash = mock_build.return_value.issuer_name_hash
        ocsp_resp.issuer_key_hash = mock_build.return_value.issuer_key_hash
        ocsp_resp.certificate_status = OCSPCertStatus.REVOKED
        mock_load.return_value = ocsp_resp
        cache = MagicMock()
        self.assertFalse(_ocsp_callback(conn, b"stapled", self._setup_user_data(cache=cache)))
        cache.__setitem__.assert_called_once_with(mock_build.return_value, ocsp_resp)

    @patch("pymongo.ocsp_support._build_ocsp_request")
    @patch("pymongo.ocsp_support._verify_response", return_value=1)
    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension", return_value=None)
    def test_stapled_good(
        self, _mock_get_ext, mock_issuer, mock_load, _mock_verify_resp, mock_build
    ):
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        mock_build.return_value = Mock()
        ocsp_resp = Mock()
        ocsp_resp.response_status = OCSPResponseStatus.SUCCESSFUL
        # Must appear to cover the peer certificate.
        ocsp_resp.serial_number = mock_build.return_value.serial_number
        ocsp_resp.issuer_name_hash = mock_build.return_value.issuer_name_hash
        ocsp_resp.issuer_key_hash = mock_build.return_value.issuer_key_hash
        ocsp_resp.certificate_status = OCSPCertStatus.GOOD
        mock_load.return_value = ocsp_resp
        cache = MagicMock()
        self.assertTrue(_ocsp_callback(conn, b"stapled", self._setup_user_data(cache=cache)))
        cache.__setitem__.assert_called_once_with(mock_build.return_value, ocsp_resp)

    @patch("pymongo.ocsp_support._build_ocsp_request")
    @patch("pymongo.ocsp_support._verify_response", return_value=1)
    @patch("pymongo.ocsp_support._load_der_ocsp_response")
    @patch("pymongo.ocsp_support._get_issuer_cert")
    @patch("pymongo.ocsp_support._get_extension", return_value=None)
    def test_stapled_other_cert_rejected(
        self, _mock_get_ext, mock_issuer, mock_load, _mock_verify_resp, mock_build
    ):
        # A mismatched CertID is rejected and not cached.
        conn = self._setup_conn()
        mock_issuer.return_value = Mock()
        mock_build.return_value = Mock()
        ocsp_resp = Mock()
        ocsp_resp.response_status = OCSPResponseStatus.SUCCESSFUL
        ocsp_resp.serial_number = Mock()  # != request serial
        ocsp_resp.certificate_status = OCSPCertStatus.GOOD
        mock_load.return_value = ocsp_resp
        cache = MagicMock()
        self.assertFalse(_ocsp_callback(conn, b"stapled", self._setup_user_data(cache=cache)))
        cache.__setitem__.assert_not_called()


def _generate_key():
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def _generate_cert(serial, common_name, cert_key, issuer_cert=None, issuer_key=None):
    """Create a real certificate, optionally signed by an issuer."""
    builder = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)]))
        .issuer_name(
            issuer_cert.subject
            if issuer_cert is not None
            else x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
        )
        .public_key(cert_key.public_key())
        .serial_number(serial)
        .not_valid_before(datetime.now(timezone.utc) - timedelta(hours=1))
        .not_valid_after(datetime.now(timezone.utc) + timedelta(days=1))
        .add_extension(BasicConstraints(ca=issuer_cert is None, path_length=None), critical=True)
    )
    return builder.sign(issuer_key if issuer_key is not None else cert_key, hashes.SHA256())


def _generate_response(cert, issuer, issuer_key, status):
    """Create a real, correctly issuer-signed OCSP response for a certificate."""
    now = datetime.now(timezone.utc).replace(microsecond=0)
    response = (
        OCSPResponseBuilder()
        .add_response(
            cert=cert,
            issuer=issuer,
            algorithm=hashes.SHA1(),
            cert_status=status,
            this_update=now - timedelta(minutes=2),
            next_update=now + timedelta(hours=1),
            revocation_time=now - timedelta(minutes=3)
            if status == OCSPCertStatus.REVOKED
            else None,
            revocation_reason=None,
        )
        .responder_id(ocsp.OCSPResponderEncoding.NAME, issuer)
        .sign(issuer_key, hashes.SHA256())
    )
    return response.public_bytes(serialization.Encoding.DER)


class _FakeConn:
    """Stand-in for OpenSSL.SSL.Connection that returns real certificates."""

    def __init__(self, cert, chain):
        self._cert = cert
        self._chain = chain

    def get_peer_certificate(self, as_cryptography=False):
        return self._cert

    def get_verified_chain(self, as_cryptography=False):
        return self._chain


class TestStapledCertId(unittest.TestCase):
    """A stapled response must cover the peer certificate."""

    @classmethod
    def setUpClass(cls):
        cls.root_key = _generate_key()
        cls.root = _generate_cert(100, "Test Root", cls.root_key)
        cls.peer_key = _generate_key()
        cls.peer = _generate_cert(901, "test-server", cls.peer_key, cls.root, cls.root_key)
        cls.other_key = _generate_key()
        cls.other = _generate_cert(902, "other.invalid", cls.other_key, cls.root, cls.root_key)

    def _callback_data(self):
        user_data = Mock()
        user_data.check_ocsp_endpoint = True
        user_data.ocsp_response_cache = _OCSPCache()
        return user_data

    def _request_for(self, cert):
        return OCSPRequestBuilder().add_certificate(cert, self.root, hashes.SHA1()).build()

    def test_stapled_other_cert_rejected(self):
        # A mismatched CertID is rejected and not cached.
        staple = _generate_response(self.other, self.root, self.root_key, OCSPCertStatus.GOOD)
        user_data = self._callback_data()
        conn = cast("Connection", _FakeConn(self.peer, [self.root]))
        self.assertFalse(_ocsp_callback(conn, staple, user_data))
        # Nothing was cached.
        self.assertEqual(len(user_data.ocsp_response_cache._data), 0)

    def test_stapled_peer_good_accepted(self):
        staple = _generate_response(self.peer, self.root, self.root_key, OCSPCertStatus.GOOD)
        user_data = self._callback_data()
        conn = cast("Connection", _FakeConn(self.peer, [self.root]))
        self.assertTrue(_ocsp_callback(conn, staple, user_data))
        self.assertEqual(
            user_data.ocsp_response_cache[self._request_for(self.peer)].certificate_status,
            OCSPCertStatus.GOOD,
        )

    def test_stapled_peer_revoked_rejected(self):
        staple = _generate_response(self.peer, self.root, self.root_key, OCSPCertStatus.REVOKED)
        user_data = self._callback_data()
        conn = cast("Connection", _FakeConn(self.peer, [self.root]))
        self.assertFalse(_ocsp_callback(conn, staple, user_data))
        # Revoked is conclusive, so the response SHOULD be cached per the spec.
        self.assertEqual(
            user_data.ocsp_response_cache[self._request_for(self.peer)].certificate_status,
            OCSPCertStatus.REVOKED,
        )


if __name__ == "__main__":
    unittest.main()
