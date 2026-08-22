from pathlib import Path

p = Path(r'E:\project\mitLab\src\raft\raft.go')
b = p.read_bytes()
s = b.decode('utf-8', errors='replace')
print('bytes:', len(b))
print('utf8_ok:', '\ufffd' not in s)
print('replacement_chars:', s.count('\ufffd'))
print('has_DBG:', 'DBG' in s)
print('fmt_imported:', '"fmt"' in s)
print('head_hex:', b[:32].hex())
for i, line in enumerate(s.splitlines(), 1):
    if '\ufffd' in line:
        print('bad_line', i, ascii(line[:120]))
