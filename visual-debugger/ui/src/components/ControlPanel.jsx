/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
import React from 'react';

const ControlPanel = ({ onTimeRangeChange, onPlaybackControl, playbackSpeed, isPlaying }) => {
    return (
        <div className="control-panel">
            <div className="playback-controls">
                <button onClick={() => onPlaybackControl('play')} disabled={isPlaying}>
                    ▶ Play
                </button>
                <button onClick={() => onPlaybackControl('pause')} disabled={!isPlaying}>
                    ⏸ Pause
                </button>
                <button onClick={() => onPlaybackControl('stop')}>
                    ⏹ Stop
                </button>
            </div>

            <div className="speed-control">
                <label>Speed: {playbackSpeed}x</label>
                <input
                    type="range"
                    min="0.1"
                    max="10"
                    step="0.1"
                    value={playbackSpeed}
                    onChange={(e) => onPlaybackControl('speed', parseFloat(e.target.value))}
                />
            </div>

            <div className="time-range-selector">
                <label>Time Range:</label>
                <input type="datetime-local" onChange={(e) => onTimeRangeChange({ start: e.target.value })} />
                <span> to </span>
                <input type="datetime-local" onChange={(e) => onTimeRangeChange({ end: e.target.value })} />
            </div>
        </div>
    );
};

export default ControlPanel;
