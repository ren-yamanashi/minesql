package model

import "list"

_elementIDs: [for id, _ in elements {id}]

// 仕様書のどこから写したか。section は lines の行の上で最も近い見出し、lines は module.file の行番号
#Source: {
	section: string
	lines:   [...int]
}

#Example: {
	title?: string
	given:  string
	steps?: [...string]
	result: string
}

#Ref: {
	kind:   "module" | "sdr"
	target: string
}

// 構成要素に付く項目に共通の欄
_item: {
	of: string
	if !list.Contains(_elementIDs, of) {
		_ofIsElement: error("unknown element: \(of)")
	}
	source:    #Source
	notes?:    [...string]
	examples?: [...#Example]
	refs?:     [...#Ref]
}

#Element: {
	name:    string
	parent?: string
	if parent != _|_ {
		if !list.Contains(_elementIDs, parent) {
			_parentIsElement: error("unknown element: \(parent)")
		}
	}
	boundary: bool | *false
	summary:  string
	kinds?: [string]:      string
	attributes?: [string]: string
	source?: #Source
}

#Relation: {
	from: string
	to:   string
	if !list.Contains(_elementIDs, from) {
		_fromIsElement: error("unknown element: \(from)")
	}
	if !list.Contains(_elementIDs, to) {
		_toIsElement: error("unknown element: \(to)")
	}
	label?: string
	source: #Source
}

#Responsibility: {
	_item
	does: bool
	text: string
}

#Term: {
	_item
	name:       string
	definition: string
}

#Rationale: {
	_item
	claim:    string
	because?: [...string]
}

#Flow: {
	_item
	name:    string
	_stepID: or([for id, _ in steps {id}])
	steps: [string]: {
		kind: "action" | "decision"
		if kind == "action" {
			text:   string
			notes?: [...string]
			next?:  _stepID
		}
		if kind == "decision" {
			question: string
			yes:      _stepID
			no:       _stepID
		}
	}
}

#Bounds: {
	min: number
	max: number
}

#Rule: {
	_item
	shape: "invariant" | "decision-table" | "ordered-trial" | "formula" | "lookup" | "reaction"
	if shape == "invariant" {
		statement: string
		bounds?:   #Bounds
		exceptions?: [...{
			when:      string
			statement: string
			bounds?:   #Bounds
		}]
	}
	if shape == "decision-table" {
		on?:        string
		hitPolicy:  "first" | "unique"
		conditions: [...string]
		rows: [...{
			when:   [...("yes" | "no" | "any")]
			then:   string
			_cells: len(when) & len(conditions)
		}]
	}
	if shape == "ordered-trial" {
		on?: string
		cases: [...{
			when: string
			then: string
		}]
		otherwise: string
	}
	if shape == "formula" {
		name:       string
		expression: string
		terms?: [...{
			term:    string
			meaning: string
		}]
	}
	if shape == "lookup" {
		name:   string
		keys:   [...string]
		values: [...string]
		rows: [...{
			key:         [...string]
			value:       [...string]
			_keyCells:   len(key) & len(keys)
			_valueCells: len(value) & len(values)
		}]
		otherwise?: string
	}
	if shape == "reaction" {
		on:    string
		when?: string
		then:  string
	}
}

#Layout: {
	_item
	name: string
	base: string
	fields: [...{
		name:    string
		at:      number | string
		size:    number | string
		unit:    "byte" | "bit"
		meaning: string
		values?: [string]: string
	}]
}

#Reference: {
	source: #Source
	title:  string
	url:    string
}

// 仕様書にあってモデルに入れない行と、その理由。part があるときは、行のうち part に書いた部分だけを入れない
#Excluded: {
	lines:  [...int]
	part?:  string
	reason: string
}

module: {
	name: string
	// 仕様書のファイル。リポジトリの直下からのパス
	file:    string
	summary: string
	source:  #Source
}
elements: [string]:         #Element
relations: [string]:        #Relation
responsibilities: [string]: #Responsibility
terms: [string]:            #Term
rationales: [string]:       #Rationale
flows: [string]:            #Flow
rules: [string]:            #Rule
layouts: [string]:          #Layout
references: [string]:       #Reference
excluded: [string]:         #Excluded
