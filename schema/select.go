/*
 * Copyright 2024 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package schema

const maxSelectNum = 5

// receiveN returns index -1 for reader closure or -2 for context cancellation.
func receiveN[T any](chosenList []int, ss []*stream[T], closed, done <-chan struct{}) (int, *streamItem[T], bool) {
	switch len(chosenList) {
	case 1:
		select {
		case <-closed:
			return -1, nil, false
		case <-done:
			return -2, nil, false
		case item, ok := <-ss[chosenList[0]].items:
			return chosenList[0], &item, ok
		}
	case 2:
		select {
		case <-closed:
			return -1, nil, false
		case <-done:
			return -2, nil, false
		case item, ok := <-ss[chosenList[0]].items:
			return chosenList[0], &item, ok
		case item, ok := <-ss[chosenList[1]].items:
			return chosenList[1], &item, ok
		}
	case 3:
		select {
		case <-closed:
			return -1, nil, false
		case <-done:
			return -2, nil, false
		case item, ok := <-ss[chosenList[0]].items:
			return chosenList[0], &item, ok
		case item, ok := <-ss[chosenList[1]].items:
			return chosenList[1], &item, ok
		case item, ok := <-ss[chosenList[2]].items:
			return chosenList[2], &item, ok
		}
	case 4:
		select {
		case <-closed:
			return -1, nil, false
		case <-done:
			return -2, nil, false
		case item, ok := <-ss[chosenList[0]].items:
			return chosenList[0], &item, ok
		case item, ok := <-ss[chosenList[1]].items:
			return chosenList[1], &item, ok
		case item, ok := <-ss[chosenList[2]].items:
			return chosenList[2], &item, ok
		case item, ok := <-ss[chosenList[3]].items:
			return chosenList[3], &item, ok
		}
	case 5:
		select {
		case <-closed:
			return -1, nil, false
		case <-done:
			return -2, nil, false
		case item, ok := <-ss[chosenList[0]].items:
			return chosenList[0], &item, ok
		case item, ok := <-ss[chosenList[1]].items:
			return chosenList[1], &item, ok
		case item, ok := <-ss[chosenList[2]].items:
			return chosenList[2], &item, ok
		case item, ok := <-ss[chosenList[3]].items:
			return chosenList[3], &item, ok
		case item, ok := <-ss[chosenList[4]].items:
			return chosenList[4], &item, ok
		}
	default:
		panic("invalid number of selected streams")
	}
}
