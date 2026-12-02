import io

import msoffcrypto


def decrypt_excel_bytes(file_bytes: bytes, file_password: str) -> io.BytesIO:
    encrypted = io.BytesIO(file_bytes)

    file = msoffcrypto.OfficeFile(encrypted)
    file.load_key(password=file_password)

    decrypted = io.BytesIO()
    file.decrypt(decrypted)
    return decrypted
