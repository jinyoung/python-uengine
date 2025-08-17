#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
BlockFinder와 Inclusive-OR Join 데모 스크립트

이 스크립트는 복합 BPMN 프로세스에서 OR-Join의 WaitSet이 어떻게 
동적으로 계산되고 관리되는지를 보여줍니다.
"""

from collections import defaultdict
from typing import Dict, Set
import json

from block_finder import (
    Definitions, SequenceFlow, FlowNode, Task, StartEvent, EndEvent,
    ExclusiveGateway, ParallelGateway, InclusiveGateway,
    build_or_join_blocks, complete_ex
)


def create_demo_process() -> Definitions:
    """
    데모용 복합 프로세스 생성:
    
    Start → ParallelSplit → [
        Branch1: InclusiveSplit → [TaskA, TaskB] → InclusiveJoin
        Branch2: ExclusiveSplit → [TaskC, TaskD] → InclusiveJoin  
        Branch3: TaskE → InclusiveJoin
    ] → End
    """
    
    nodes = {
        'start': StartEvent(id='start', name='프로세스 시작'),
        'par_split': ParallelGateway(id='par_split', name='병렬 분기'),
        'inc_split': InclusiveGateway(id='inc_split', name='포괄 분기'),
        'task_a': Task(id='task_a', name='작업 A'),
        'task_b': Task(id='task_b', name='작업 B'),
        'exc_split': ExclusiveGateway(id='exc_split', name='배타 분기'),
        'task_c': Task(id='task_c', name='작업 C'),
        'task_d': Task(id='task_d', name='작업 D'),
        'task_e': Task(id='task_e', name='작업 E'),
        'inc_join': InclusiveGateway(id='inc_join', name='포괄 조인'),
        'end': EndEvent(id='end', name='프로세스 종료')
    }
    
    flows = {
        'f1': SequenceFlow(id='f1', sourceRef='start', targetRef='par_split'),
        'f2': SequenceFlow(id='f2', sourceRef='par_split', targetRef='inc_split'),
        'f3': SequenceFlow(id='f3', sourceRef='par_split', targetRef='exc_split'),
        'f4': SequenceFlow(id='f4', sourceRef='par_split', targetRef='task_e'),
        'f5': SequenceFlow(id='f5', sourceRef='inc_split', targetRef='task_a'),
        'f6': SequenceFlow(id='f6', sourceRef='inc_split', targetRef='task_b'),
        'f7': SequenceFlow(id='f7', sourceRef='exc_split', targetRef='task_c'),
        'f8': SequenceFlow(id='f8', sourceRef='exc_split', targetRef='task_d', defaultFlow=True),
        'f9': SequenceFlow(id='f9', sourceRef='task_a', targetRef='inc_join'),
        'f10': SequenceFlow(id='f10', sourceRef='task_b', targetRef='inc_join'),
        'f11': SequenceFlow(id='f11', sourceRef='task_c', targetRef='inc_join'),
        'f12': SequenceFlow(id='f12', sourceRef='task_d', targetRef='inc_join'),
        'f13': SequenceFlow(id='f13', sourceRef='task_e', targetRef='inc_join'),
        'f14': SequenceFlow(id='f14', sourceRef='inc_join', targetRef='end')
    }
    
    # 연결 설정
    nodes['start'].outgoing = ['f1']
    nodes['par_split'].incoming = ['f1']
    nodes['par_split'].outgoing = ['f2', 'f3', 'f4']
    nodes['inc_split'].incoming = ['f2']
    nodes['inc_split'].outgoing = ['f5', 'f6']
    nodes['task_a'].incoming = ['f5']
    nodes['task_a'].outgoing = ['f9']
    nodes['task_b'].incoming = ['f6']
    nodes['task_b'].outgoing = ['f10']
    nodes['exc_split'].incoming = ['f3']
    nodes['exc_split'].outgoing = ['f7', 'f8']
    nodes['task_c'].incoming = ['f7']
    nodes['task_c'].outgoing = ['f11']
    nodes['task_d'].incoming = ['f8']
    nodes['task_d'].outgoing = ['f12']
    nodes['task_e'].incoming = ['f4']
    nodes['task_e'].outgoing = ['f13']
    nodes['inc_join'].incoming = ['f9', 'f10', 'f11', 'f12', 'f13']
    nodes['inc_join'].outgoing = ['f14']
    nodes['end'].incoming = ['f14']
    
    return Definitions(flowNode=nodes, sequenceFlow=flows)


class ProcessEngine:
    """간단한 프로세스 엔진 시뮬레이터"""
    
    def __init__(self, definitions: Definitions):
        self.definitions = definitions
        self.or_join_blocks = build_or_join_blocks(definitions)
        self.state = {
            'workItems': set(),
            'inclusiveJoinContext': defaultdict(lambda: {'expected': set(), 'arrived': set()}),
            'completed': set()
        }
        
    def start_process(self):
        """프로세스 시작"""
        print("🚀 프로세스 시작")
        self.state['workItems'].add('start')
        
    def execute_step(self, node_id: str, conditions: Dict[str, bool] = None):
        """한 스텝 실행"""
        if node_id not in self.state['workItems']:
            print(f"❌ {node_id}는 실행 가능한 상태가 아닙니다.")
            return False
            
        conditions = conditions or {}
        node = self.definitions.flowNode[node_id]
        
        print(f"\n📋 '{node.name}' ({node_id}) 실행 중...")
        
        # complete_ex 호출
        next_nodes, taken_flows, patch = complete_ex(
            self.definitions, self.state, node_id, conditions, self.or_join_blocks
        )
        
        # 상태 업데이트
        self.state['workItems'].discard(node_id)
        self.state['completed'].add(node_id)
        
        for next_node in next_nodes:
            self.state['workItems'].add(next_node)
            
        # OR-Join 컨텍스트 패치 적용
        for jref, updates in patch.items():
            self.state['inclusiveJoinContext'][jref]['expected'].update(updates['expectedAdd'])
            self.state['inclusiveJoinContext'][jref]['arrived'].update(updates['arrivedAdd'])
            
        # 결과 출력
        if taken_flows:
            flows_str = ', '.join(taken_flows)
            print(f"  ↳ 선택된 흐름: {flows_str}")
            
        if next_nodes:
            next_names = [self.definitions.flowNode[nid].name for nid in next_nodes]
            print(f"  ↳ 다음 작업: {', '.join(next_names)}")
            
        # OR-Join 상태 체크
        self._check_or_join_ready()
        
        return True
        
    def _check_or_join_ready(self):
        """OR-Join 발화 조건 체크"""
        for jref, context in self.state['inclusiveJoinContext'].items():
            expected = context['expected']
            arrived = context['arrived']
            
            if expected and expected.issubset(arrived) and jref in self.state['workItems']:
                join_name = self.definitions.flowNode[jref].name
                print(f"  🎯 '{join_name}' 발화 준비됨! (expected: {len(expected)}, arrived: {len(arrived)})")
                
    def show_status(self):
        """현재 상태 출력"""
        print(f"\n📊 현재 상태:")
        print(f"  실행 대기: {list(self.state['workItems'])}")
        print(f"  완료: {list(self.state['completed'])}")
        
        for jref, context in self.state['inclusiveJoinContext'].items():
            if context['expected'] or context['arrived']:
                join_name = self.definitions.flowNode[jref].name
                print(f"  {join_name} WaitSet:")
                print(f"    - Expected: {context['expected']}")
                print(f"    - Arrived: {context['arrived']}")
                print(f"    - Ready: {context['expected'].issubset(context['arrived'])}")
                
    def is_or_join_ready(self, join_id: str) -> bool:
        """OR-Join이 발화 준비되었는지 확인"""
        context = self.state['inclusiveJoinContext'][join_id]
        expected = context['expected']
        arrived = context['arrived']
        return expected and expected.issubset(arrived)


def demo_scenario_1():
    """시나리오 1: 모든 브랜치 활성화"""
    print("="*60)
    print("시나리오 1: 모든 브랜치 활성화")
    print("="*60)
    
    defs = create_demo_process()
    engine = ProcessEngine(defs)
    
    # 블록 정보 출력
    blocks = engine.or_join_blocks
    print(f"\n🔍 OR-Join 블록 분석 결과:")
    for jref, block in blocks.items():
        join_name = defs.flowNode[jref].name
        print(f"  {join_name}:")
        print(f"    - Region: {block.regionNodes}")
        print(f"    - Entry Frontier: {block.entryFrontier}")
        print(f"    - Frontier→Incoming 매핑:")
        for frontier, incomings in block.frontierToJoinIncoming.items():
            print(f"      {frontier} → {incomings}")
    
    engine.start_process()
    engine.show_status()
    
    # 실행 스텝들
    steps = [
        ('start', {}),
        ('par_split', {}),  # 모든 브랜치로 분기
        ('inc_split', {'f5': True, 'f6': True}),  # TaskA, TaskB 모두 선택
        ('exc_split', {'f7': True}),  # TaskC 선택
        ('task_a', {}),
        ('task_b', {}),
        ('task_c', {}),
        ('task_e', {}),
    ]
    
    for node_id, conditions in steps:
        if engine.execute_step(node_id, conditions):
            engine.show_status()
            
            # OR-Join 준비되면 실행
            if engine.is_or_join_ready('inc_join'):
                print(f"\n🎯 포괄 조인 발화!")
                engine.execute_step('inc_join')
                engine.show_status()
        else:
            break
            
    # 마지막 스텝
    if 'end' in engine.state['workItems']:
        engine.execute_step('end')
        print(f"\n✅ 프로세스 완료!")


def demo_scenario_2():
    """시나리오 2: 일부 브랜치만 활성화"""
    print("\n" + "="*60)
    print("시나리오 2: 일부 브랜치만 활성화")
    print("="*60)
    
    defs = create_demo_process()
    engine = ProcessEngine(defs)
    
    engine.start_process()
    
    # 실행 스텝들 (TaskB는 선택하지 않음)
    steps = [
        ('start', {}),
        ('par_split', {}),
        ('inc_split', {'f5': True, 'f6': False}),  # TaskA만 선택
        ('exc_split', {'f7': False}),  # Default로 TaskD 선택
        ('task_a', {}),
        ('task_d', {}),
        ('task_e', {}),
    ]
    
    for node_id, conditions in steps:
        if engine.execute_step(node_id, conditions):
            engine.show_status()
            
            if engine.is_or_join_ready('inc_join'):
                print(f"\n🎯 포괄 조인 발화!")
                engine.execute_step('inc_join')
                engine.show_status()
                break
                
    if 'end' in engine.state['workItems']:
        engine.execute_step('end')
        print(f"\n✅ 프로세스 완료!")


if __name__ == '__main__':
    demo_scenario_1()
    demo_scenario_2()
    
    print("\n" + "="*60)
    print("데모 완료! 🎉")
    print("="*60)
    print("\n주요 특징:")
    print("• BlockFinder가 OR-Join의 Region과 Entry Frontier를 정적으로 계산")
    print("• 실행 시 실제로 통과한 Frontier만 WaitSet에 추가 (동적)")
    print("• expected ⊆ arrived 조건으로 OR-Join 발화 결정")
    print("• 완전 stateless API (complete_ex)로 외부 상태 변경 없음") 