"""Validate live-turn external input and interrupt in the existing probe thread."""
import json
from pathlib import Path
import sys
import threading

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from collab_probe.codex_probe import prepare_config,reject_approval,item_types
from openai_codex import ApprovalMode,ExternalMessage,Sandbox
from openai_codex.api import Thread
from openai_codex.client import CodexClient


def main():
    work=ROOT/'.state/codex-probe'
    report={'experimental_api':False,'stages':[]}
    thread_id=json.loads((ROOT/'reports/codex-runtime-probe.json').read_text())['thread_id']
    try:
        with CodexClient(prepare_config(work,Path.home()/'.codex'),approval_handler=reject_approval) as client:
            timer=threading.Timer(120,client.close);timer.daemon=True;timer.start()
            try:
                client.initialize();client.thread_resume(thread_id);thread=Thread(client,thread_id)
                active=thread.turn('继续隔离验证：请用两段话说明任务恢复的作用，并在最后一行列出本回合收到的所有子任务编号与标记。稍后会输入 C2 的结果。不要调用工具。',approval_mode=ApprovalMode.deny_all,sandbox=Sandbox.read_only)
                joined=thread.turn(ExternalMessage(tool_name='collab_probe',content='子任务 C2 已完成，标记 LIVE_RESULT_OK。'),approval_mode=ApprovalMode.deny_all,sandbox=Sandbox.read_only)
                final=active.run();joined.run()
                report['stages'].append({'stage':'external_result_during_active_turn','same_turn':active.id==joined.id,
                                         'final_response':final.final_response,'items':item_types(final.items),
                                         'passed':active.id==joined.id and 'LIVE_RESULT_OK' in (final.final_response or '')})
                print(json.dumps(report['stages'][-1],ensure_ascii=False),flush=True)
                cancellation=thread.turn('继续隔离验证：只输出一篇2000字关于消息去重的解释，不调用工具。',approval_mode=ApprovalMode.deny_all,sandbox=Sandbox.read_only)
                cancellation.interrupt()
                try:cancellation.run()
                except Exception as exc:report['interrupt_exception_type']=type(exc).__name__
                read=thread.read(include_turns=True)
                status=read.thread.turns[-1].status.value
                report['stages'].append({'stage':'interrupt_turn','status':status,'passed':status=='interrupted'})
                print(json.dumps(report['stages'][-1]),flush=True)
            finally:timer.cancel()
        report['passed']=all(stage['passed'] for stage in report['stages'])
    except Exception as exc:
        report['passed']=False;report['error_type']=type(exc).__name__
        report['error_summary']=str(exc)[:300] if isinstance(exc,AttributeError) else 'Runtime request failed; inspect locally.'
        print(json.dumps({'failed':report['error_type'],'summary':report['error_summary']}),flush=True)
    (ROOT/'reports/codex-controls-probe.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    return 0 if report['passed'] else 1


if __name__=='__main__':raise SystemExit(main())
