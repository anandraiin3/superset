/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { render } from 'spec/helpers/testing-library';
import { ZoomConfigControl } from './ZoomConfigControl';
import { ZoomConfigs } from './types';

jest.mock('./ZoomConfigsChart', () => () => (
  <div data-testid="zoom-configs-chart" />
));

const mockFixedValue: ZoomConfigs = {
  type: 'FIXED',
  configs: { zoom: 2, width: 100, height: 100 },
  values: { 0: { width: 100, height: 100 }, 1: { width: 100, height: 100 } },
};

test('onBaseWidthChange does not emit console.log calls', () => {
  const consoleSpy = jest.spyOn(console, 'log').mockImplementation(() => {});
  const onChange = jest.fn();

  const { rerender } = render(
    <ZoomConfigControl
      name="zoom_config"
      value={mockFixedValue}
      onChange={onChange}
    />,
  );

  // Simulate the component receiving a new width by re-rendering with updated value
  const updatedValue: ZoomConfigs = {
    ...mockFixedValue,
    configs: { ...mockFixedValue.configs, width: 200 },
  };

  rerender(
    <ZoomConfigControl
      name="zoom_config"
      value={updatedValue}
      onChange={onChange}
    />,
  );

  expect(consoleSpy).not.toHaveBeenCalled();
  consoleSpy.mockRestore();
});

test('renders without crashing with a valid FIXED config', () => {
  const { container } = render(
    <ZoomConfigControl
      name="zoom_config"
      value={mockFixedValue}
      onChange={jest.fn()}
    />,
  );

  expect(container).toBeInTheDocument();
});
