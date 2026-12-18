import { createDemoApp } from './app.js';
const state = JSON.parse(document.querySelector('#db3-state').textContent);
createDemoApp(state.data).mount('#app');
