import asyncio,sys
from pathlib import Path
from unittest.mock import AsyncMock
sys.path.insert(0,str(Path(__file__).resolve().parent/'microf-search'))
import main
import pytest
@pytest.mark.parametrize('count',[0,1,150])
def test_complete_single_read_matches_expected(monkeypatch,count):
    rows=[{'id':str(i+1),'contact':'10','tag':str(i+1)} for i in range(count)]
    read=AsyncMock(return_value={'contactTags':rows});monkeypatch.setattr(main,'ac_get',read)
    assert asyncio.run(main._contact_tag_state('10','20'))==('present' if count>=20 else 'absent')
    read.assert_awaited_once_with('contacts/10/contactTags')
@pytest.mark.parametrize('payload',[{}, {'contactTags':None},{'contactTags':[{'id':'1','tag':'20','contact':'OTHER'}]},{'contactTags':[{'tag':'20','contact':'10'}]}])
def test_untrusted_response_fails_closed_without_write(monkeypatch,payload):
    monkeypatch.setattr(main,'ac_get',AsyncMock(return_value=payload))
    post=AsyncMock();monkeypatch.setattr(main,'ac_post',post)
    assert asyncio.run(main._apply_tag_if_missing('10','20'))==main._TAG_PRECHECK_FAILED
    post.assert_not_awaited()
def test_uncertain_write_is_read_only_reconciled_no_retry(monkeypatch):
    read=AsyncMock(side_effect=[{'contactTags':[]},{'contactTags':[{'id':'1','contact':'10','tag':'20'}]}])
    monkeypatch.setattr(main,'ac_get',read)
    post=AsyncMock(side_effect=TimeoutError);monkeypatch.setattr(main,'ac_post',post)
    assert asyncio.run(main._apply_tag_if_missing('10','20'))==main._TAG_APPLIED_RECONCILED
    post.assert_awaited_once();assert read.await_count==2
