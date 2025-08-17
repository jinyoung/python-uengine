# -*- coding: utf-8 -*-
import pytest
from collections import defaultdict, deque
from typing import Dict, List, Set

from block_finder import (
    Definitions, SequenceFlow, FlowNode, Task, StartEvent, EndEvent,
    ExclusiveGateway, ParallelGateway, InclusiveGateway,
    OrJoinBlock, build_or_join_blocks, complete, complete_ex
)


class TestBlockFinder:
    
    def create_complex_process(self) -> Definitions:
        """
        복합 구조 테스트 프로세스:
        
        Start → ParallelSplit → [
            Branch1: InclusiveSplit → [Path1A, Path1B] → InclusiveJoin
            Branch2: ExclusiveSplit → [Path2A, Path2B] → InclusiveJoin  
            Branch3: Task3 → InclusiveJoin
        ]
        """
        
        # FlowNodes 생성
        nodes = {
            'start': StartEvent(id='start', name='Start'),
            'parallel_split': ParallelGateway(id='parallel_split', name='ParallelSplit'),
            'inclusive_split1': InclusiveGateway(id='inclusive_split1', name='InclusiveSplit1'),
            'task1a': Task(id='task1a', name='Task1A'),
            'task1b': Task(id='task1b', name='Task1B'),
            'exclusive_split2': ExclusiveGateway(id='exclusive_split2', name='ExclusiveSplit2'),
            'task2a': Task(id='task2a', name='Task2A'),
            'task2b': Task(id='task2b', name='Task2B'),
            'task3': Task(id='task3', name='Task3'),
            'inclusive_join': InclusiveGateway(id='inclusive_join', name='InclusiveJoin'),
            'end': EndEvent(id='end', name='End')
        }
        
        # SequenceFlows 생성
        flows = {
            'sf1': SequenceFlow(id='sf1', sourceRef='start', targetRef='parallel_split'),
            'sf2': SequenceFlow(id='sf2', sourceRef='parallel_split', targetRef='inclusive_split1'),
            'sf3': SequenceFlow(id='sf3', sourceRef='parallel_split', targetRef='exclusive_split2'),
            'sf4': SequenceFlow(id='sf4', sourceRef='parallel_split', targetRef='task3'),
            'sf5': SequenceFlow(id='sf5', sourceRef='inclusive_split1', targetRef='task1a'),
            'sf6': SequenceFlow(id='sf6', sourceRef='inclusive_split1', targetRef='task1b'),
            'sf7': SequenceFlow(id='sf7', sourceRef='exclusive_split2', targetRef='task2a'),
            'sf8': SequenceFlow(id='sf8', sourceRef='exclusive_split2', targetRef='task2b', defaultFlow=True),
            'sf9': SequenceFlow(id='sf9', sourceRef='task1a', targetRef='inclusive_join'),
            'sf10': SequenceFlow(id='sf10', sourceRef='task1b', targetRef='inclusive_join'),
            'sf11': SequenceFlow(id='sf11', sourceRef='task2a', targetRef='inclusive_join'),
            'sf12': SequenceFlow(id='sf12', sourceRef='task2b', targetRef='inclusive_join'),
            'sf13': SequenceFlow(id='sf13', sourceRef='task3', targetRef='inclusive_join'),
            'sf14': SequenceFlow(id='sf14', sourceRef='inclusive_join', targetRef='end')
        }
        
        # Incoming/Outgoing 설정
        nodes['start'].outgoing = ['sf1']
        nodes['parallel_split'].incoming = ['sf1']
        nodes['parallel_split'].outgoing = ['sf2', 'sf3', 'sf4']
        nodes['inclusive_split1'].incoming = ['sf2']
        nodes['inclusive_split1'].outgoing = ['sf5', 'sf6']
        nodes['task1a'].incoming = ['sf5']
        nodes['task1a'].outgoing = ['sf9']
        nodes['task1b'].incoming = ['sf6']
        nodes['task1b'].outgoing = ['sf10']
        nodes['exclusive_split2'].incoming = ['sf3']
        nodes['exclusive_split2'].outgoing = ['sf7', 'sf8']
        nodes['task2a'].incoming = ['sf7']
        nodes['task2a'].outgoing = ['sf11']
        nodes['task2b'].incoming = ['sf8']
        nodes['task2b'].outgoing = ['sf12']
        nodes['task3'].incoming = ['sf4']
        nodes['task3'].outgoing = ['sf13']
        nodes['inclusive_join'].incoming = ['sf9', 'sf10', 'sf11', 'sf12', 'sf13']
        nodes['inclusive_join'].outgoing = ['sf14']
        nodes['end'].incoming = ['sf14']
        
        return Definitions(flowNode=nodes, sequenceFlow=flows)
    
    def test_build_or_join_blocks(self):
        """OR-Join 블록 생성 테스트"""
        defs = self.create_complex_process()
        blocks = build_or_join_blocks(defs)
        
        # inclusive_join 하나만 있어야 함
        assert len(blocks) == 1
        assert 'inclusive_join' in blocks
        
        block = blocks['inclusive_join']
        
        # Region nodes 검증 (postdominated 영역)
        expected_region = {
            'inclusive_split1', 'task1a', 'task1b', 'exclusive_split2', 
            'task2a', 'task2b', 'task3', 'inclusive_join'
        }
        assert block.regionNodes == expected_region
        
        # Entry frontier 검증 (Region 밖→안으로 들어오는 flows)
        expected_frontier = {'sf2', 'sf3', 'sf4'}  # parallel_split에서 region으로 들어오는 flows
        assert block.entryFrontier == expected_frontier
        
        # Frontier to join incoming 매핑 검증
        assert 'sf2' in block.frontierToJoinIncoming
        assert 'sf3' in block.frontierToJoinIncoming
        assert 'sf4' in block.frontierToJoinIncoming
        
        # sf2는 inclusive_split1을 거쳐 sf9, sf10으로 갈 수 있음
        assert 'sf9' in block.frontierToJoinIncoming['sf2']
        assert 'sf10' in block.frontierToJoinIncoming['sf2']
        
        # sf3는 exclusive_split2를 거쳐 sf11 또는 sf12로 갈 수 있음
        assert 'sf11' in block.frontierToJoinIncoming['sf3']
        assert 'sf12' in block.frontierToJoinIncoming['sf3']
        
        # sf4는 task3을 거쳐 sf13으로 감
        assert 'sf13' in block.frontierToJoinIncoming['sf4']
    
    def test_complete_ex_parallel_split(self):
        """Parallel Split 완료 테스트"""
        defs = self.create_complex_process()
        blocks = build_or_join_blocks(defs)
        
        # parallel_split 완료
        next_nodes, taken_flows, patch = complete_ex(
            defs, {}, 'parallel_split', {}, blocks
        )
        
        # 3개 브랜치로 모두 분기
        assert len(next_nodes) == 3
        assert set(next_nodes) == {'inclusive_split1', 'exclusive_split2', 'task3'}
        assert set(taken_flows) == {'sf2', 'sf3', 'sf4'}
        
        # Parallel Split은 단순 분기: expected 업데이트는 하위 gateway에서 처리
        # 따라서 patch는 비어있어야 함
        assert not patch or 'inclusive_join' not in patch
    
    def test_complete_ex_inclusive_split(self):
        """Inclusive Split 완료 테스트"""
        defs = self.create_complex_process()
        blocks = build_or_join_blocks(defs)
        
        # 조건 설정: task1a만 선택
        conditions = {'sf5': True, 'sf6': False}
        
        next_nodes, taken_flows, patch = complete_ex(
            defs, {}, 'inclusive_split1', conditions, blocks
        )
        
        # task1a만 선택되어야 함
        assert next_nodes == ['task1a']
        assert taken_flows == ['sf5']
        
        # Inclusive Split에서 선택된 경로에 따른 expected 추가
        assert 'inclusive_join' in patch
        expected_add = patch['inclusive_join']['expectedAdd']
        assert 'sf9' in expected_add  # task1a -> inclusive_join
        assert 'sf10' not in expected_add  # task1b는 선택되지 않음
    
    def test_complete_ex_task_to_join(self):
        """Task에서 OR-Join으로 가는 완료 테스트"""
        defs = self.create_complex_process()
        blocks = build_or_join_blocks(defs)
        
        # task1a 완료
        next_nodes, taken_flows, patch = complete_ex(
            defs, {}, 'task1a', {}, blocks
        )
        
        assert next_nodes == ['inclusive_join']
        assert taken_flows == ['sf9']
        
        # arrivedAdd에 sf9가 추가되어야 함
        assert 'inclusive_join' in patch
        assert 'sf9' in patch['inclusive_join']['arrivedAdd']
    
    def test_or_join_waitset_scenario(self):
        """OR-Join WaitSet 시나리오 테스트"""
        defs = self.create_complex_process()
        blocks = build_or_join_blocks(defs)
        
        # 프로세스 상태 시뮬레이션
        state = {
            'workItems': set(),
            'inclusiveJoinContext': defaultdict(lambda: {'expected': set(), 'arrived': set()})
        }
        
        # 1. Start 완료
        next_nodes, _, patch = complete_ex(defs, state, 'start', {}, blocks)
        assert next_nodes == ['parallel_split']
        
        # 2. ParallelSplit 완료
        next_nodes, taken_flows, patch = complete_ex(defs, state, 'parallel_split', {}, blocks)
        
        # OR-Join expected 업데이트
        for jref, updates in patch.items():
            state['inclusiveJoinContext'][jref]['expected'].update(updates['expectedAdd'])
            state['inclusiveJoinContext'][jref]['arrived'].update(updates['arrivedAdd'])
        
        # 3. InclusiveSplit1 완료 (task1a, task1b 모두 선택)
        conditions = {'sf5': True, 'sf6': True}
        next_nodes, _, patch = complete_ex(defs, state, 'inclusive_split1', conditions, blocks)
        assert set(next_nodes) == {'task1a', 'task1b'}
        
        # 4. ExclusiveSplit2 완료 (task2a 선택)
        conditions = {'sf7': True, 'sf8': False}
        next_nodes, _, patch = complete_ex(defs, state, 'exclusive_split2', conditions, blocks)
        assert next_nodes == ['task2a']
        
        # 5. Task들 완료
        tasks_to_complete = ['task1a', 'task1b', 'task2a', 'task3']
        arrived_flows = []
        
        for task in tasks_to_complete:
            next_nodes, taken_flows, patch = complete_ex(defs, state, task, {}, blocks)
            arrived_flows.extend(taken_flows)
            
            # arrived 업데이트
            for jref, updates in patch.items():
                state['inclusiveJoinContext'][jref]['arrived'].update(updates['arrivedAdd'])
        
        # 6. OR-Join 발화 조건 확인
        join_ctx = state['inclusiveJoinContext']['inclusive_join']
        expected = join_ctx['expected']
        arrived = join_ctx['arrived']
        
        # expected ⊆ arrived 인지 확인
        assert expected.issubset(arrived), f"Expected: {expected}, Arrived: {arrived}"
        
        # 7. OR-Join 완료
        next_nodes, _, _ = complete_ex(defs, state, 'inclusive_join', {}, blocks)
        assert next_nodes == ['end']
    
    def test_complete_legacy_api(self):
        """기존 complete API 호환성 테스트"""
        defs = self.create_complex_process()
        blocks = build_or_join_blocks(defs)
        
        # complete API는 next_nodes만 반환해야 함
        next_nodes = complete(defs, {}, 'parallel_split', {}, blocks)
        assert len(next_nodes) == 3
        assert set(next_nodes) == {'inclusive_split1', 'exclusive_split2', 'task3'}
    
    def test_exclusive_gateway_behavior(self):
        """Exclusive Gateway 동작 테스트"""
        defs = self.create_complex_process()
        blocks = build_or_join_blocks(defs)
        
        # Default flow 테스트
        conditions = {'sf7': False}  # sf8이 default
        next_nodes, taken_flows, _ = complete_ex(defs, {}, 'exclusive_split2', conditions, blocks)
        
        assert next_nodes == ['task2b']
        assert taken_flows == ['sf8']
        
        # 조건 만족 flow 테스트
        conditions = {'sf7': True, 'sf8': False}
        next_nodes, taken_flows, _ = complete_ex(defs, {}, 'exclusive_split2', conditions, blocks)
        
        assert next_nodes == ['task2a']
        assert taken_flows == ['sf7']


def create_simple_or_process() -> Definitions:
    """
    간단한 OR-Join 테스트용 프로세스:
    Start → InclusiveSplit → [TaskA, TaskB] → InclusiveJoin → End
    """
    nodes = {
        'start': StartEvent(id='start', name='Start'),
        'or_split': InclusiveGateway(id='or_split', name='OR Split'),
        'task_a': Task(id='task_a', name='Task A'),
        'task_b': Task(id='task_b', name='Task B'), 
        'or_join': InclusiveGateway(id='or_join', name='OR Join'),
        'end': EndEvent(id='end', name='End')
    }
    
    flows = {
        'sf1': SequenceFlow(id='sf1', sourceRef='start', targetRef='or_split'),
        'sf2': SequenceFlow(id='sf2', sourceRef='or_split', targetRef='task_a'),
        'sf3': SequenceFlow(id='sf3', sourceRef='or_split', targetRef='task_b'),
        'sf4': SequenceFlow(id='sf4', sourceRef='task_a', targetRef='or_join'),
        'sf5': SequenceFlow(id='sf5', sourceRef='task_b', targetRef='or_join'),
        'sf6': SequenceFlow(id='sf6', sourceRef='or_join', targetRef='end')
    }
    
    # 연결 설정
    nodes['start'].outgoing = ['sf1']
    nodes['or_split'].incoming = ['sf1']
    nodes['or_split'].outgoing = ['sf2', 'sf3']
    nodes['task_a'].incoming = ['sf2']
    nodes['task_a'].outgoing = ['sf4']
    nodes['task_b'].incoming = ['sf3']
    nodes['task_b'].outgoing = ['sf5']
    nodes['or_join'].incoming = ['sf4', 'sf5']
    nodes['or_join'].outgoing = ['sf6']
    nodes['end'].incoming = ['sf6']
    
    return Definitions(flowNode=nodes, sequenceFlow=flows)


class TestSimpleOrJoin:
    
    def test_simple_or_join_blocks(self):
        """간단한 OR-Join 블록 테스트"""
        defs = create_simple_or_process()
        blocks = build_or_join_blocks(defs)
        
        assert len(blocks) == 1
        assert 'or_join' in blocks
        
        block = blocks['or_join']
        assert block.regionNodes == {'or_split', 'task_a', 'task_b', 'or_join'}
        assert block.entryFrontier == {'sf1'}
        assert block.frontierToJoinIncoming['sf1'] == {'sf4', 'sf5'}
    
    def test_simple_or_join_execution(self):
        """간단한 OR-Join 실행 테스트"""
        defs = create_simple_or_process()
        blocks = build_or_join_blocks(defs)
        
        state = {
            'inclusiveJoinContext': defaultdict(lambda: {'expected': set(), 'arrived': set()})
        }
        
        # 1. Start → OR Split (frontier 통과 시 expected 설정)
        next_nodes, _, patch = complete_ex(defs, state, 'start', {}, blocks)
        assert next_nodes == ['or_split']
        
        # Expected 업데이트
        for jref, updates in patch.items():
            state['inclusiveJoinContext'][jref]['expected'].update(updates['expectedAdd'])
        
        expected = state['inclusiveJoinContext']['or_join']['expected']
        assert expected == {'sf4', 'sf5'}
        
        # 2. OR Split → Task A, B (둘 다 선택)
        conditions = {'sf2': True, 'sf3': True}
        next_nodes, taken_flows, patch = complete_ex(defs, state, 'or_split', conditions, blocks)
        assert set(next_nodes) == {'task_a', 'task_b'}
        
        # 3. Task A 완료
        next_nodes, _, patch = complete_ex(defs, state, 'task_a', {}, blocks)
        assert next_nodes == ['or_join']
        
        # Arrived 업데이트
        for jref, updates in patch.items():
            state['inclusiveJoinContext'][jref]['arrived'].update(updates['arrivedAdd'])
        
        arrived = state['inclusiveJoinContext']['or_join']['arrived']
        assert 'sf4' in arrived
        
        # 4. Task B 완료
        next_nodes, _, patch = complete_ex(defs, state, 'task_b', {}, blocks)
        
        # Arrived 업데이트
        for jref, updates in patch.items():
            state['inclusiveJoinContext'][jref]['arrived'].update(updates['arrivedAdd'])
        
        arrived = state['inclusiveJoinContext']['or_join']['arrived']
        expected = state['inclusiveJoinContext']['or_join']['expected']
        
        # 이제 expected ⊆ arrived
        assert expected.issubset(arrived)
        
        # 5. OR Join 완료
        next_nodes, _, _ = complete_ex(defs, state, 'or_join', {}, blocks)
        assert next_nodes == ['end']


if __name__ == '__main__':
    pytest.main([__file__, '-v']) 