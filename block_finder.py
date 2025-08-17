# -*- coding: utf-8 -*-
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Callable, Tuple
from collections import defaultdict, deque

# ---------------------------------
# BPMN 모델 (BPMN 명칭만 사용)
# ---------------------------------

@dataclass
class SequenceFlow:
    id: str
    sourceRef: str
    targetRef: str
    conditionExpression: Optional[Callable[[dict], bool]] = None
    defaultFlow: bool = False

@dataclass
class FlowNode:
    id: str
    name: str
    outgoing: List[str] = field(default_factory=list)  # SequenceFlow.id
    incoming: List[str] = field(default_factory=list)

@dataclass
class Task(FlowNode):
    pass

@dataclass
class StartEvent(FlowNode):
    pass

@dataclass
class EndEvent(FlowNode):
    pass

@dataclass
class ExclusiveGateway(FlowNode):
    pass

@dataclass
class ParallelGateway(FlowNode):
    # split / join 판정은 in/out 차수로
    pass

@dataclass
class InclusiveGateway(FlowNode):
    # OR-split / OR-join 모두 이 타입 사용
    pass

@dataclass
class Definitions:
    flowNode: Dict[str, FlowNode]
    sequenceFlow: Dict[str, SequenceFlow]

# ---------------------------------
# BlockFinder for Inclusive-OR Join
# ---------------------------------

@dataclass
class OrJoinBlock:
    joinRef: str                                  # InclusiveGateway(Join)의 id
    regionNodes: Set[str]                         # postdominated 영역 (FlowNode.id)
    entryFrontier: Set[str]                       # Region 밖→안으로 들어오는 SequenceFlow.id
    frontierToJoinIncoming: Dict[str, Set[str]]   # frontier SF -> {join.incoming SF}

def _successors(defs: Definitions, node_id: str) -> List[str]:
    n = defs.flowNode[node_id]
    return [defs.sequenceFlow[sf].targetRef for sf in n.outgoing]

def _predecessors(defs: Definitions, node_id: str) -> List[str]:
    n = defs.flowNode[node_id]
    return [defs.sequenceFlow[sf].sourceRef for sf in n.incoming]

def _compute_postdominators(defs: Definitions, sink_id: str) -> Dict[str, Set[str]]:
    """
    OR-Join을 위한 간단한 region 계산:
    sink에서 역방향으로 도달 가능한 모든 노드를 region에 포함
    (정교한 postdominator 대신 실용적 접근)
    """
    nodes = set(defs.flowNode.keys())
    region_nodes = set()
    
    # sink에서 역방향 DFS
    visited = set()
    stack = [sink_id]
    
    while stack:
        node = stack.pop()
        if node in visited:
            continue
        visited.add(node)
        region_nodes.add(node)
        
        # 역방향 탐색 (incoming edges)
        preds = _predecessors(defs, node)
        for pred in preds:
            if pred not in visited:
                stack.append(pred)
    
    # postdominator 형태로 반환 (호환성)
    postdom = {}
    for node_id in nodes:
        if node_id in region_nodes:
            postdom[node_id] = {sink_id}
        else:
            postdom[node_id] = set()
            
    return postdom

def _can_reach_without_passing(defs: Definitions, start: str, target: str, avoid: Set[str]) -> bool:
    """start에서 target으로 avoid 노드들을 거치지 않고 도달 가능한지 확인"""
    if start == target:
        return True
    if start in avoid:
        return False
        
    visited = set()
    stack = [start]
    
    while stack:
        node = stack.pop()
        if node in visited or node in avoid:
            continue
        visited.add(node)
        
        succs = _successors(defs, node)
        for succ in succs:
            if succ == target:
                return True
            if succ not in visited and succ not in avoid:
                stack.append(succ)
    
    return False

def _is_inclusive_join(defs: Definitions, node_id: str) -> bool:
    n = defs.flowNode[node_id]
    return isinstance(n, InclusiveGateway) and len(n.incoming) >= 2

def _is_parallel_join(defs: Definitions, nid: str) -> bool:
    n = defs.flowNode[nid]
    return isinstance(n, ParallelGateway) and len(n.incoming) >= 2

def build_or_join_blocks(defs: Definitions) -> Dict[str, OrJoinBlock]:
    """
    모든 Inclusive-OR Join에 대해 Block(Region/Frontier/Mapping) 사전 계산
    """
    blocks: Dict[str, OrJoinBlock] = {}

    for nid, node in defs.flowNode.items():
        if not _is_inclusive_join(defs, nid):
            continue

        J = nid
        
        # OR-Join을 위한 더 실용적인 region 계산
        # J에서 역방향으로 탐색하되, Start나 다른 Join은 제외
        region_nodes = set()
        visited = set()
        stack = [J]
        
        while stack:
            cur = stack.pop()
            if cur in visited:
                continue
            visited.add(cur)
            region_nodes.add(cur)
            
            # 역방향 탐색 - 단, Start 이벤트나 다른 Gateway까지만
            preds = _predecessors(defs, cur)
            for pred in preds:
                pred_node = defs.flowNode[pred]
                # Start 이벤트는 region에 포함하지 않음
                if isinstance(pred_node, StartEvent):
                    continue
                # Parallel Gateway는 region에 포함하지 않음 (split/join 모두)
                if isinstance(pred_node, ParallelGateway):
                    continue
                # 다른 Inclusive Join은 region에 포함하지 않음
                if _is_inclusive_join(defs, pred) and pred != J:
                    continue
                if pred not in visited:
                    stack.append(pred)

        # entry frontier: region 밖 -> 안으로 들어오는 flows
        entry: Set[str] = set()
        for sf_id, sf in defs.sequenceFlow.items():
            if sf.sourceRef not in region_nodes and sf.targetRef in region_nodes:
                entry.add(sf_id)

        # frontier -> join incoming 매핑
        f2in: Dict[str, Set[str]] = defaultdict(set)
        for f in entry:
            start = defs.sequenceFlow[f].targetRef
            # region 내부에서 J로 가는 경로 추적
            stack = [start]
            visited = set()
            while stack:
                cur = stack.pop()
                if cur in visited:
                    continue
                visited.add(cur)
                
                # cur에서 J로 직행하는 flow 찾기
                for sf_id in defs.flowNode[cur].outgoing:
                    sf = defs.sequenceFlow[sf_id]
                    if sf.targetRef == J:
                        f2in[f].add(sf.id)
                
                # region 내부 다음 노드로 계속
                for sf_id in defs.flowNode[cur].outgoing:
                    nxt = defs.sequenceFlow[sf_id].targetRef
                    if nxt in region_nodes and nxt != J and nxt not in visited:
                        stack.append(nxt)

        blocks[J] = OrJoinBlock(
            joinRef=J,
            regionNodes=region_nodes,
            entryFrontier=entry,
            frontierToJoinIncoming=dict(f2in)
        )
    return blocks

# ---------------------------------
# stateless 실행기: complete / complete_ex
# ---------------------------------

def _is_parallel_split(defs: Definitions, nid: str) -> bool:
    n = defs.flowNode[nid]
    return isinstance(n, ParallelGateway) and len(n.outgoing) >= 2

def _is_inclusive_split(defs: Definitions, nid: str) -> bool:
    n = defs.flowNode[nid]
    return isinstance(n, InclusiveGateway) and len(n.outgoing) >= 2

def _is_exclusive_split(defs: Definitions, nid: str) -> bool:
    n = defs.flowNode[nid]
    return isinstance(n, ExclusiveGateway) and len(n.outgoing) >= 1

def _is_exclusive_join(defs: Definitions, nid: str) -> bool:
    n = defs.flowNode[nid]
    return isinstance(n, ExclusiveGateway) and len(n.incoming) >= 2

def _update_or_join_expected_for_flows(
    defs: Definitions,
    taken_flows: List[str], 
    orJoinBlocks: Optional[Dict[str, OrJoinBlock]], 
    or_join_patch: Dict[str, dict]
):
    """실제로 선택된 flows에 대해 OR-Join expected를 동적으로 계산하여 업데이트"""
    if not orJoinBlocks:
        return
        
    for sf_id in taken_flows:
        for jref, blk in orJoinBlocks.items():
            # OR-Join으로 직접 들어가는 flow인 경우 expected에 추가
            target = defs.sequenceFlow[sf_id].targetRef
            if target == jref:
                or_join_patch[jref]["expectedAdd"].add(sf_id)
            # Region 내부의 flow에서 동적 경로 계산
            elif target in blk.regionNodes:
                dynamic_incomings = _compute_dynamic_expected_for_flow(
                    defs, sf_id, jref, blk.regionNodes
                )
                for incoming in dynamic_incomings:
                    or_join_patch[jref]["expectedAdd"].add(incoming)

def _compute_dynamic_expected_for_flow(
    defs: Definitions, 
    flow_id: str, 
    join_id: str, 
    region_nodes: Set[str]
) -> Set[str]:
    """특정 flow에서 시작하여 join까지 도달 가능한 실제 incoming들을 계산"""
    start_node = defs.sequenceFlow[flow_id].targetRef
    if start_node not in region_nodes:
        return set()
    
    reachable_incomings = set()
    visited = set()
    stack = [start_node]
    
    while stack:
        node = stack.pop()
        if node in visited:
            continue
        visited.add(node)
        
        # 현재 노드가 join이면 들어오는 flow를 기록
        if node == join_id:
            # flow_id가 이 노드로 직접 들어오는 경우는 이미 처리됨
            continue
            
        # 현재 노드의 outgoing flows 확인
        for sf_id in defs.flowNode[node].outgoing:
            sf = defs.sequenceFlow[sf_id]
            if sf.targetRef == join_id:
                reachable_incomings.add(sf.id)
            elif sf.targetRef in region_nodes and sf.targetRef not in visited:
                stack.append(sf.targetRef)
                
    return reachable_incomings

def complete_ex(
    definitions: Definitions,
    processInstanceState: dict,
    completedFlowNodeRef: str,
    sequenceFlowConditionEvaluation: Dict[str, bool],
    orJoinBlocks: Optional[Dict[str, OrJoinBlock]] = None,
) -> Tuple[List[str], List[str], Dict[str, dict]]:
    """
    확장 API (stateless):
      반환값: (nextFlowNodeRef[], takenSequenceFlowRef[], inclusiveJoinContextPatch)

    inclusiveJoinContextPatch 형식:
      {
        orJoinRef: {
          "expectedAdd": set( joinIncomingSequenceFlowRef ),
          "arrivedAdd": set( joinIncomingSequenceFlowRef ),
          # 필요 시 "expectedRemove"/"arrivedRemove" 등 추가 가능
        },
        ...
      }
    """
    defs = definitions
    state = processInstanceState or {}
    work = set(state.get("workItems", set()))

    # 결과 컨테이너
    next_nodes: List[str] = []
    taken_flows: List[str] = []
    or_join_patch: Dict[str, dict] = defaultdict(lambda: {"expectedAdd": set(), "arrivedAdd": set()})

    n = defs.flowNode[completedFlowNodeRef]

    def _emit(sf_id: str):
        nonlocal next_nodes, taken_flows
        taken_flows.append(sf_id)
        next_nodes.append(defs.sequenceFlow[sf_id].targetRef)

        # OR-Join으로 직접 들어가는 flow인 경우 arrivedAdd에 기록
        if orJoinBlocks:
            for jref, blk in orJoinBlocks.items():
                t = defs.sequenceFlow[sf_id].targetRef
                if t == jref:
                    or_join_patch[jref]["arrivedAdd"].add(sf_id)

    # --- 분기/조인 처리 ---
    # 1) 일반 노드 (Task/Start/중간이벤트)
    if not isinstance(n, (ExclusiveGateway, InclusiveGateway, ParallelGateway)):
        for sf_id in n.outgoing:
            sf = defs.sequenceFlow[sf_id]
            ok = sequenceFlowConditionEvaluation.get(sf.id, True)
            if ok or sf.defaultFlow:
                _emit(sf_id)
        
        # 일반 노드의 outgoing에 대해 OR-Join expected 업데이트
        _update_or_join_expected_for_flows(defs, taken_flows, orJoinBlocks, or_join_patch)
        return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch

    # 2) Gateways
    # Parallel Split
    if _is_parallel_split(defs, n.id):
        for sf_id in n.outgoing:
            _emit(sf_id)
        
        # Parallel Split은 단순 분기: expected 업데이트는 하위 gateway에서 처리
        return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch

    # Parallel Join (모든 incoming 도착 시 통과) - stateless: patch만 계산, 판단은 호출측이
    if _is_parallel_join(defs, n.id):
        # 조인 self 발화는 호출측에서 arrived 집계로 판단 (여기서는 바로 통과하지 않음)
        # 필요 시: workItems에 조인 노드가 올라와 있고, state.parallelJoinContext로
        # 발화 가능 여부를 판단 후, 발화 시 이 함수가 조인을 completed로 호출되도록.
        for sf_id in n.outgoing:
            _emit(sf_id)
        return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch

    # Inclusive Split
    if _is_inclusive_split(defs, n.id):
        selected: List[str] = []
        defaults: List[str] = []
        for sf_id in n.outgoing:
            sf = defs.sequenceFlow[sf_id]
            ev = sequenceFlowConditionEvaluation.get(sf.id, None)
            if sf.defaultFlow and ev is None:
                defaults.append(sf_id)
            elif bool(ev):
                selected.append(sf_id)
        if not selected and defaults:
            selected = defaults
        for sf_id in selected:
            _emit(sf_id)
        
        # Inclusive Split의 선택된 flows에 대해 OR-Join expected 업데이트
        _update_or_join_expected_for_flows(defs, taken_flows, orJoinBlocks, or_join_patch)
        return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch

    # Inclusive Join (arrived/expected는 patch를 통해 호출측 상태에 반영)
    if _is_inclusive_join(defs, n.id):
        # 조인이 발화되어 '완료'로 들어왔다는 전제에서, 조인 통과 토큰 방출
        for sf_id in n.outgoing:
            _emit(sf_id)
        return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch

    # Exclusive Split
    if _is_exclusive_split(defs, n.id):
        chosen = None
        default_sf = None
        for sf_id in n.outgoing:
            sf = defs.sequenceFlow[sf_id]
            if sf.defaultFlow:
                default_sf = sf_id
            elif sequenceFlowConditionEvaluation.get(sf.id, False):
                chosen = sf_id
                break
        if not chosen and default_sf:
            chosen = default_sf
        if chosen:
            _emit(chosen)
        
        # Exclusive Split의 선택된 flow에 대해 OR-Join expected 업데이트
        _update_or_join_expected_for_flows(defs, taken_flows, orJoinBlocks, or_join_patch)
        return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch

    # Exclusive Join (단순 머지)
    if _is_exclusive_join(defs, n.id):
        for sf_id in n.outgoing:
            _emit(sf_id)
        return list(dict.fromkeys(next_nodes)), list(dict.fromkeys(taken_flows)), or_join_patch

    # 기타: 통과 없음
    return [], [], or_join_patch

def complete(
    definitions: Definitions,
    processInstanceState: dict,
    completedFlowNodeRef: str,
    sequenceFlowConditionEvaluation: Dict[str, bool],
    orJoinBlocks: Optional[Dict[str, OrJoinBlock]] = None,
) -> List[str]:
    """
    원래 계약을 지키는 경량 API: 다음 enqueue 대상만 반환.
    (WaitSet/arrived 반영은 호출측이 complete_ex의 patch를 이용해 상태에 적용)
    """
    next_nodes, _, _ = complete_ex(
        definitions, processInstanceState, completedFlowNodeRef,
        sequenceFlowConditionEvaluation, orJoinBlocks
    )
    return next_nodes 