"""
进度正文格式化回归测试（去切片、整段一帧）：

  F1 长文本整段返回，不再按 24 字切开
  F2 单换行转 Markdown 硬换行 \n\n（正文真正断行，规范化保留）
  F3 已有双换行不被叠加成三换行
  F4 空文本返回空串，不报错
  F5 \r\n / \r 归一化，不残留控制字符
  F6 拼回/还原后正文不丢字
  F7 content 整段一帧发送、reasoning 双路保留、首尾标记包裹、两端一致
  F8 ```text 代码块内保持单换行、块标记完整
  F9 标记帧前后带换行：围栏与 HTML 注释独占行，代码块闭合、标记不黏行
  F10 嵌套代码块：输出自带 ```mermaid 时围栏自适应、内部换行不破坏

背景：
  2026-12-14 早期按 24 字切片，是为让 Trae 把 reasoning_content 渲染成
  可展开多行思考块（单个大 delta 会被压成一行状态提示）。进度正文改走
  delta.content 后，Trae 对正文按 Markdown 把连续 delta 拼接后统一渲染，
  切片不再有收益、只徒增 SSE 帧数，故去掉切片、整段一帧；换行规范化
  （硬换行 + 代码块保护）是独立需求，继续保留。

运行：C:/Python314/python.exe tests/test_zhanlu_kilo_progress_slice.py
"""
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(ROOT, "app"))

from routes import _format_progress  # noqa: E402

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print("  PASS  %s" % name)
    else:
        FAIL += 1
        print("  FAIL  %s  %s" % (name, detail))


def test_format():
    long = "第一步查看目录内容，第二步统计文件数量，第三步回复结论并结束任务"
    out = _format_progress(long)
    check("F1 返回 str 而非切片列表", isinstance(out, str), type(out).__name__)
    check("F1 长文本整段未切开", out == long, repr(out))

    two_lines = "第一行说明\n第二行结论"
    out2 = _format_progress(two_lines)
    check("F2 单换行转双换行", "\n\n" in out2, repr(out2))
    check("F6 去硬换行后还原原文", out2.replace("\n\n", "\n") == two_lines)

    check("F3 已有双换行不叠加", _format_progress("A\n\nB") == "A\n\nB")

    check("F4 空文本返回空串", _format_progress("") == "")

    crlf = "甲\r\n乙\r丙"
    out4 = _format_progress(crlf)
    check("F5 CR 归一化无残留", "\r" not in out4, repr(out4))
    check("F6 CRLF 后正文还原", out4.replace("\n\n", "\n") == "甲\n乙\n丙")


def test_content_channel():
    """进度双路发送：reasoning 保留 + content 整段一帧，首尾标记防污染。"""
    import inspect
    import routes
    src = inspect.getsource(routes._zhanlu_stream_with_heartbeat)
    check("F7 回退默认关闭双通道", routes.ZHANLU_PROGRESS_AS_CONTENT is False)
    check("F7 开关按 adapter 配置读取",
          '"progress_as_content", ZHANLU_PROGRESS_AS_CONTENT' in src
          and "getattr(" in src,
          "未见从 adapter 读取 progress_as_content")
    check("F7 _emit_progress 用局部开关", "if progress_as_content:" in src)
    check("F7 有 content 帧构造函数", "_progress_content_frame" in src)
    check("F7 content 整段一帧发送",
          "_progress_content_frame(_format_progress(text))" in src,
          "未见 _format_progress(text) 直接进 content 帧")
    check("F7 不再按片循环发送", "for piece in" not in src, "仍有切片循环")
    check("F7 content 帧带首尾标记",
          "PROGRESS_FRAME_PREFIX" in src and "PROGRESS_FRAME_SUFFIX" in src)
    check("F7 reasoning 通道保留", "yield _progress_frame(text)" in src)
    # 标记与适配器剥离常量一致（防止两端漂移）
    sys.path.insert(0, os.path.join(ROOT, "app", "adapters"))
    from zhanlu_kilo import ZhanluKiloAdapter
    check("F7 标记两端一致",
          routes.PROGRESS_MARK_BEGIN == ZhanluKiloAdapter._PROGRESS_MARK_BEGIN
          and routes.PROGRESS_MARK_END == ZhanluKiloAdapter._PROGRESS_MARK_END)


def test_frame_isolation():
    """F9 标记帧前后带换行：围栏与 HTML 注释独占行，代码块正确闭合、标记不裸露。"""
    import re
    import routes
    begin, end = routes.PROGRESS_MARK_BEGIN, routes.PROGRESS_MARK_END
    pre, suf = routes.PROGRESS_FRAME_PREFIX, routes.PROGRESS_FRAME_SUFFIX
    check("F9 前缀含标记+尾随双换行", pre == "\n" + begin + "\n\n", repr(pre))
    check("F9 后缀含前导双换行+标记", suf == "\n\n" + end + "\n", repr(suf))

    # 拼两段（各含一个代码块），模拟 Trae 收到的完整正文
    seg1 = "[完成] bash — 端口\n```text\nport 445: True\n```"
    seg2 = "[完成] bash — 路由\n```text\nroute ok\n```"
    stream = pre + _format_progress(seg1) + suf + pre + _format_progress(seg2) + suf

    # 闭合围栏 ``` 之后必须是换行（独占行），不能有标记或文字黏在后面
    bad_fence = []
    for m in re.finditer(r"```", stream):
        if stream[m.start():m.start() + 8] == "```text\n":
            continue  # 开围栏
        if stream[m.end():m.end() + 1] != "\n":
            bad_fence.append(stream[m.start():m.start() + 30])
    check("F9 闭合围栏全部独占行", not bad_fence, str(bad_fence))

    # 每个 BEGIN/END 标记必须独占一行（前后均为换行）
    bad_mark = []
    for mark in (begin, end):
        for m in re.finditer(re.escape(mark), stream):
            if (stream[m.start() - 1:m.start()] != "\n"
                    or stream[m.end():m.end() + 1] != "\n"):
                bad_mark.append(stream[m.start() - 5:m.end() + 5])
    check("F9 标记全部独占行", not bad_mark, str(bad_mark))

    # 段间不会黏成一行：上一段闭合围栏与下一段标记之间有换行
    check("F9 段落分隔清晰", "```\n\n" + end in stream and begin + "\n\n" in stream)


def test_codeblock():
    """代码块内保持单换行、块标记完整，块外说明文字仍转硬换行。"""
    raw = "[完成] bash — 查找命令\n```text\nline one\nline two\nline three\n```"
    out = _format_progress(raw)
    check("F8 代码块标记完整", out.count("```text") == 1 and out.count("```") == 2,
          repr(out))
    check("F8 块内单换行无空行", "line one\nline two\nline three" in out, repr(out))
    check("F8 块外说明文字保留", "[完成] bash" in out)
    # 块外那一行单换行应被转成硬换行
    check("F8 块外转硬换行", "[完成] bash — 查找命令\n\n```text" in out, repr(out))
    check("F1 代码块整段未切开", out.startswith("[完成]") and out.endswith("```"))


def test_nested_fence():
    """F10 嵌套代码块：输出里自带 ```mermaid 时围栏自适应、内部换行不破坏。"""
    import inspect
    inner = "# 看板\n```mermaid\ngraph LR\n  A-->B\n  B-->C\n```\n结束"
    runs = [len(x) for x in __import__("re").findall(r"`+", inner)] or [0]
    fence = "`" * max(3, max(runs) + 1)
    check("F10 围栏比内部长", len(fence) == 4, "fence=%r" % fence)

    full = "[完成] bash — 读progress.md\n" + fence + "text\n" + inner + "\n" + fence
    out = _format_progress(full)
    check("F10 mermaid 内部单换行保留", "graph LR\n  A-->B\n  B-->C" in out, repr(out))
    check("F10 内外围栏都未被改", out.count(fence) == 2 and "```mermaid" in out, repr(out))
    check("F10 块外说明硬换行", "[完成] bash — 读progress.md\n\n" in out, repr(out))

    # 对应 ZhanluKiloProgress._tool_text() 真的生成自适应围栏
    sys.path.insert(0, os.path.join(ROOT, "app"))
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "_zp", os.path.join(ROOT, "app", "zhanlu_kilo_progress.py"))
    zp = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(zp)
    src = inspect.getsource(zp.ZhanluKiloProgress._tool_text)
    check("F10 block 用自适应围栏", "max(runs) + 1" in src and "findall" in src)


def main():
    print("=== zhanlu progress format tests ===")
    test_format()
    test_content_channel()
    test_frame_isolation()
    test_codeblock()
    test_nested_fence()
    print("\nPASS=%d FAIL=%d" % (PASS, FAIL))
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
