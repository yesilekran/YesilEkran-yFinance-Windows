# -*- mode: python ; coding: utf-8 -*-
# YeşilEkran-yFinance (Windows): tek dosya exe. Veri köprüsü yalnızca standart kütüphane kullanır; ek paket/WebView2 gerekmez.
datas = [('YesilEkran-yFinance.html', '.'), ('bist_symbols.json', '.'), ('world_markets.json', '.')]
hiddenimports = ['data_bridge']

a = Analysis(
    ['yesilekran_server.py'],
    pathex=[],
    binaries=[],
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    excludes=['tkinter', 'unittest', 'pydoc', 'yaml'],
    noarchive=False,
    optimize=0,
)
pyz = PYZ(a.pure)

exe = EXE(
    pyz,
    a.scripts,
    a.binaries,
    a.datas,
    [],
    name='YesilEkran-yFinance',
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,       # UPX: tek dosyada açılışı yavaşlatır ve antivirüs yanlış alarmı artırır
    upx_exclude=[],
    runtime_tmpdir=None,
    console=True,
    disable_windowed_traceback=False,
    argv_emulation=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    icon=['YesilEkran.ico'],
)
