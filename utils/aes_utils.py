"""AES-128-ECB 加解密工具（用于 WeChat CDN 媒体）"""

from __future__ import annotations

import base64
from typing import Optional

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.primitives import padding as sym_padding


def encrypt_aes_ecb(plaintext: bytes, key: bytes) -> bytes:
    """AES-128-ECB 加密（PKCS7 填充）"""
    padder = sym_padding.PKCS7(128).padder()
    padded = padder.update(plaintext) + padder.finalize()
    cipher = Cipher(algorithms.AES(key), modes.ECB())
    enc = cipher.encryptor()
    return enc.update(padded) + enc.finalize()


def decrypt_aes_ecb(ciphertext: bytes, key: bytes) -> bytes:
    """AES-128-ECB 解密（PKCS7 填充）"""
    cipher = Cipher(algorithms.AES(key), modes.ECB())
    dec = cipher.decryptor()
    padded = dec.update(ciphertext) + dec.finalize()
    unpadder = sym_padding.PKCS7(128).unpadder()
    return unpadder.update(padded) + unpadder.finalize()


def parse_aes_key(media: dict) -> Optional[bytes]:
    """从 CDN 媒体引用中解析 AES 密钥

    密钥可以是:
      - base64 → 16 原始字节（直接使用）
      - base64 → 32 hex 字符 → 解析 hex → 16 字节
    """
    raw = media.get("aes_key")
    if not raw:
        return None

    decoded = base64.b64decode(raw)
    if len(decoded) == 16:
        return decoded
    if len(decoded) == 32:
        hex_str = decoded.decode("ascii")
        if all(c in "0123456789abcdefABCDEF" for c in hex_str):
            return bytes.fromhex(hex_str)
    return decoded[:16]
